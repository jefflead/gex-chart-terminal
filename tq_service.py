import logging
import os
import queue
import threading
import time
import math
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from tq_proxy import TqApi, TqAuth


logger = logging.getLogger("tq_service")


TQ_API_INIT_TIMEOUT_SEC = max(5.0, float(os.environ.get("TQ_API_INIT_TIMEOUT_SEC", "120")))
# 退出时 TqApi.close() 断连可能长时间阻塞（网络等待 / 内部线程 join）。
# 放到独立 daemon 线程里执行并限时等待，超时即放弃，避免把整个 shutdown 拖死。
TQ_API_CLOSE_TIMEOUT_SEC = max(0.5, min(30.0, float(os.environ.get("TQ_API_CLOSE_TIMEOUT_SEC", "3.0"))))
TQ_SUB_IDLE_TTL_SEC = max(60, int(os.environ.get("TQ_SUB_IDLE_TTL_SEC", "1800")))
TQ_SUB_MAX_COUNT = max(1, int(os.environ.get("TQ_SUB_MAX_COUNT", "60")))
# 订阅超时：并发冷订阅时任务要排队串行处理，25s 很容易被排队耗时吃满而误报 stage=queued
TQ_SUB_WAIT_TIMEOUT_SEC = max(25.0, float(os.environ.get("TQ_SUB_WAIT_TIMEOUT_SEC", "60")))
# 订阅就绪的 K 线下限：远月/低流动性合约历史条数本就远少于 data_length，
# 不要求拉满 target_len，达到下限且首尾时间戳有效即放行，缺口交给增量继续补齐
TQ_SUB_MIN_READY_BARS = max(20, int(os.environ.get("TQ_SUB_MIN_READY_BARS", "60")))
# 新订阅后最多在行情线程里等多久让 K 线历史补齐（超过即先放行，缺口交给增量刷新；
# 之前硬编码 6s，遇到表头占位行/冷门合约会一直等满，拖慢后续所有队列任务）
TQ_SUB_READY_WAIT_SEC = max(0.5, min(10.0, float(os.environ.get("TQ_SUB_READY_WAIT_SEC", "2.0"))))
TQ_SUB_PRUNE_INTERVAL_SEC = max(5, int(os.environ.get("TQ_SUB_PRUNE_INTERVAL_SEC", "30")))
# 订阅池淘汰检查节流间隔（入队前/循环中都会节流调用，避免每任务加锁扫描）
TQ_SUB_PRUNE_CHECK_MIN_SEC = 1.0
# 队列深度超过该值时，开始丢弃排队中的后台/预热任务（用户请求保留），保留末尾少量后台任务
TQ_QUEUE_SHED_THRESHOLD = max(8, int(os.environ.get("TQ_QUEUE_SHED_THRESHOLD", "24")))
TQ_BG_SUB_KEEP_WHEN_CONGESTED = max(0, int(os.environ.get("TQ_BG_SUB_KEEP_WHEN_CONGESTED", "2")))
# 后台/预热类订阅任务的等待上限（相对 TQ_SUB_WAIT_TIMEOUT_SEC 的比例），
# 用户请求优先；后台任务等不到就放弃，不长时间钉在共享队列里
TQ_BG_SUB_RESERVE_RATIO = min(0.95, max(0.1, float(os.environ.get("TQ_BG_SUB_RESERVE_RATIO", "0.5"))))
# 逐笔序列(get_tick_serial) 一次拉 1 万笔，在行情线程里是同步阻塞 2~3s 的大操作。
# 订阅刚完成（尤其是切品种时）先让 K 线请求返回，延迟一小段时间后再补 tick，
# 避免每次 ensure 后立刻被 tick 拉取卡住后续排队任务（表现为“切几个品种后越来越慢”）。
TQ_TICK_SUB_DELAY_SEC = max(0.0, float(os.environ.get("TQ_TICK_SUB_DELAY_SEC", "1.5")))
# 每轮主循环最多补一次 tick，且两次 tick 拉取之间至少间隔这么久，避免连续订阅时
# 每次循环都掉进 2~3s 的同步阻塞里。
TQ_TICK_SUB_MIN_INTERVAL_SEC = max(0.0, float(os.environ.get("TQ_TICK_SUB_MIN_INTERVAL_SEC", "0.6")))
# 队列/在途任务静止多久后才允许拉 tick（防止刚拉完 tick 又立刻来一个 ensure 被它挡住）；
# 静止判定由 ensure 入队与任务完成时刷新 _last_busy_at 实现
TQ_TICK_SUB_IDLE_GAP_SEC = max(0.05, float(os.environ.get("TQ_TICK_SUB_IDLE_GAP_SEC", "0.35")))


def _classify_trade_side(price: float, bid: float, ask: float, last_price, last_side: int) -> int:
    if math.isfinite(ask) and price >= ask:
        return 1
    if math.isfinite(bid) and price <= bid:
        return -1
    if last_price is not None and price > float(last_price):
        return 1
    if last_price is not None and price < float(last_price):
        return -1
    return int(last_side or 0)


def _price_key(price: float) -> str:
    """把成交价格式化为稳定的字符串 key（去除浮点尾差）。"""
    try:
        return f"{float(price):.6f}".rstrip("0").rstrip(".")
    except Exception:
        return str(price)


def _env(name: str) -> str:
    import os

    return str(os.environ.get(name, "")).strip()


@dataclass(frozen=True)
class SubKey:
    symbol: str
    bar_seconds: int


class TqKlineService:
    def __init__(self) -> None:
        self.api: Optional[TqApi] = None
        self._lock = threading.RLock()
        self._subs: Dict[SubKey, Dict[str, object]] = {}
        # 持仓分布结果缓存：key=symbol|max_bins|window_sec -> {last_dt, result}
        # 仅在 tick_last_datetime 变化时才重算，供前端轮询直接命中
        self._tick_profile_cache: Dict[str, Dict[str, object]] = {}
        self._thread: Optional[threading.Thread] = None
        self._tasks: "queue.Queue[Optional[dict]]" = queue.Queue()
        self._running = False
        self._last_prune_at = 0.0
        self._prune_in_progress = False
        self._last_prune_check_at = 0.0
        self._last_tick_sub_at = 0.0
        self._tick_defer_since = 0.0
        # 最近一次有任务入队/完成的时间：tick 拉取要等队列静止一小段后才进行
        self._last_busy_at = 0.0
        self._rebuild_requested = False
        # 在途订阅去重：同一 key 的并发请求共享同一个任务，避免重复入队
        self._inflight: Dict[SubKey, dict] = {}
        # TqApi 创建（登录 + 建连）需要十几秒到几十秒，期间无法处理订阅任务；
        # 单独后台建连，避免首个订阅请求干等超时。
        self._api_ready = threading.Event()
        self._api_error = ""
        self._api_thread: Optional[threading.Thread] = None

    def close(self) -> None:
        with self._lock:
            self._running = False
            try:
                self._tasks.put(None)
            except Exception:
                pass
            thread = self._thread
            api = self.api
        if thread and thread.is_alive():
            thread.join(timeout=3.0)
        if api is None:
            return
        # TqApi.close() 同步断连可能卡很久（网络/内部线程 join），且原调用没有超时，
        # 会拖死整个 lifespan 退出。放到 daemon 线程里执行，主线程最多等
        # TQ_API_CLOSE_TIMEOUT_SEC 秒；超时后立即返回让进程继续退出，
        # 残留的 daemon 线程随进程结束被回收。
        done = threading.Event()

        def _close_api() -> None:
            try:
                api.close()
            except Exception as exc:
                logger.debug("TqApi.close failed during shutdown: %s", exc)
            finally:
                done.set()

        threading.Thread(target=_close_api, name="tq-api-close", daemon=True).start()
        if not done.wait(timeout=TQ_API_CLOSE_TIMEOUT_SEC):
            logger.warning(
                "TqApi.close timed out after %.1fs; continue shutdown without waiting",
                TQ_API_CLOSE_TIMEOUT_SEC,
            )

    def _ensure_thread(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._running = True
            self._thread = threading.Thread(target=self._run, name="tq-kline-service", daemon=True)
            self._thread.start()

    def prewarm(self) -> None:
        """提前建连，让后续订阅不必等待 TqApi 初始化。"""
        self._ensure_thread()

    def _submit_wait(self, timeout: float) -> None:
        """向任务线程插一个短 wait_update，用于在切换品种时让新数据链路尽快追平。"""
        try:
            self._maybe_shed_queue(force=True)
            self._tasks.put({"type": "wait", "timeout": max(0.1, float(timeout))})
        except Exception:
            pass

    def _start_api_init(self) -> None:
        if self.api:
            self._api_ready.set()
            return
        if self._api_thread and self._api_thread.is_alive():
            return
        self._api_error = ""
        self._api_thread = threading.Thread(target=self._init_api_in_thread, name="tq-api-init", daemon=True)
        self._api_thread.start()

    def _init_api_in_thread(self) -> None:
        try:
            api = self._ensure_api_in_thread()
            with self._lock:
                self.api = api
            self._api_ready.set()
        except Exception as exc:
            self._api_error = str(exc)
            self._api_ready.set()

    def ensure(
        self,
        symbol: str,
        bar_seconds: int,
        data_length: int = 2000,
        *,
        background: bool = False,
        data_length_min: int = 0,
    ) -> Tuple[object, object]:
        """确保 symbol/bar_seconds 的 K 线订阅就绪并返回 (klines, quote)。

        background=True：后台/预热类任务，使用更短的等待上限，避免长时间占用共享队列。
        data_length_min>0：容忍数据缺口（如历史缓存预热不太需要满长度时放宽等待）。
        """
        sym = str(symbol or "").strip()
        if not sym:
            raise ValueError("symbol empty")
        bs = int(bar_seconds)
        if bs <= 0:
            raise ValueError("bar_seconds invalid")
        key = SubKey(symbol=sym, bar_seconds=bs)
        self._ensure_thread()
        with self._lock:
            sub = self._subs.get(key)
            if sub:
                self._touch_sub_locked(sub)
                return sub["klines"], sub["quote"]
        # 首次订阅先等建连完成（失败也放行，让任务线程把错误带给调用方）
        if not self._api_ready.wait(timeout=TQ_API_INIT_TIMEOUT_SEC):
            raise TimeoutError(f"行情连接初始化超时：{sym} {bs}s")
        _te = time.time()
        timeout = TQ_SUB_WAIT_TIMEOUT_SEC
        if background:
            # 后台/预热任务给更短的等待上限，避免长时间钉在共享队列里
            timeout = max(10.0, TQ_SUB_WAIT_TIMEOUT_SEC * TQ_BG_SUB_RESERVE_RATIO)
        # 入队前先做一次带节流的淘汰；队列确已积压时顺带丢弃一部分排队中的后台任务，
        # 防止订阅池/队列持续膨胀到远超上限（之前实测曾涨到 90+）。
        self._maybe_prune_in_thread(force=True)
        self._maybe_shed_queue()
        task = None
        owner = True
        with self._lock:
            existing = self._inflight.get(key)
            if existing is not None and not existing.get("cancel"):
                # 同一 key 已有在途任务且未被取消：直接共享等待，不重复入队
                task = existing
                owner = False
            else:
                task = {
                    "type": "ensure",
                    "key": key,
                    "symbol": sym,
                    "bar_seconds": bs,
                    "data_length": max(50, int(data_length)),
                    "background": bool(background),
                    "event": threading.Event(),
                    "error": "",
                    "stage": "queued",
                    "enq_ts": time.time(),
                    "enq_mono": time.monotonic(),
                    "cancel": False,
                }
                self._inflight[key] = task
        if owner:
            self._tasks.put(task)
            self._last_busy_at = time.time()
        # 等待订阅完成（不在调用线程里直接碰 TqApi，避免 event loop 冲突）
        if not task["event"].wait(timeout=timeout):
            waited_sec = time.time() - _te
            # 标记取消，仅当任务尚未被行情线程取走（仍 queued）时生效：
            # 出队时直接跳过；已在执行的无法中断，由 _run 在写入订阅池前丢弃结果。
            with self._lock:
                task["cancel"] = True
                if self._inflight.get(key) is task:
                    self._inflight.pop(key, None)
            raise TimeoutError(
                f"订阅超时：{sym} {bs}s stage={task.get('stage')} "
                f"等待={timeout:.1f}s 实际={waited_sec:.1f}s"
            )
        with self._lock:
            if self._inflight.get(key) is task:
                self._inflight.pop(key, None)
        if task.get("error"):
            raise RuntimeError(str(task["error"]))
        spent = time.time() - _te
        queue_delay = float(task.get("start_ts") or 0.0) - _te
        if spent > 1.0 or queue_delay > 0.3:
            logger.info("ensure %s %ss 花费=%.2fs 排队=%.2fs", sym, bs, spent, max(0.0, queue_delay))
        with self._lock:
            sub = self._subs.get(key)
            if sub is None:
                # 本任务在执行期间被取消、结果被丢弃：重来一次
                if owner and task.get("cancel"):
                    return self.ensure(symbol, bar_seconds, data_length, background=background, data_length_min=data_length_min)
                raise RuntimeError(f"订阅失败：{sym} {bs}s")
            self._touch_sub_locked(sub)
            return sub["klines"], sub["quote"]

    def snapshot_latest_bar(self, symbol: str, bar_seconds: int) -> Optional[Dict[str, float]]:
        klines, _ = self.ensure(symbol, bar_seconds)
        try:
            row = klines.iloc[-1]
        except Exception:
            return None
        bar = _row_to_bar(row, bar_seconds)
        if not bar:
            return None
        return bar

    def _ensure_api_in_thread(self) -> TqApi:
        # 建连只在 tq-api-init 线程执行；本函数只读已建好的 api
        api = self.api
        if api:
            return api
        if self._api_error:
            raise Exception(self._api_error)
        user = _env("TQ_USER")
        pwd = _env("TQ_PASS")
        if not (user and pwd):
            raise Exception("缺少 TQ_USER/TQ_PASS（快期账户）。请先在当前 PowerShell，或 gex-chart-terminal/.env 中配置后再启动/刷新。")
        auth = TqAuth(user, pwd)
        return TqApi(auth=auth, disable_print=True)

    def _run(self) -> None:
        # 仅此线程允许调用 TqApi / wait_update，避免与 FastAPI 的 asyncio 事件循环冲突
        while True:
            with self._lock:
                running = bool(self._running)
            if not running:
                break
            # 未建连时启动建连线程，期间不去碰 TqApi
            if not self.api:
                self._start_api_init()
                if not self._api_ready.wait(timeout=0.2):
                    continue
            # 有排队任务时不要先做无谓的 wait_update：任务本身会推进行情，
            # 主循环插 wait 只会让请求多等一整轮。
            while True:
                try:
                    task = self._tasks.get_nowait()
                except Exception:
                    task = None
                    break
                if task is None:
                    with self._lock:
                        self._running = False
                    break
                if isinstance(task, dict) and task.get("type") == "ensure":
                    # 已超时取消的任务：出队直接跳过，不占用行情线程
                    if task.get("cancel"):
                        try:
                            task["event"].set()
                        except Exception:
                            pass
                        logger.info(
                            "skip cancelled ensure %s %ss stage=%s",
                            task.get("symbol"),
                            task.get("bar_seconds"),
                            task.get("stage"),
                        )
                        continue
                    task["start_ts"] = time.time()
                    task["stage"] = "start"
                    try:
                        api = self._ensure_api_in_thread()
                        key: SubKey = task["key"]
                        task["stage"] = "lock"
                        with self._lock:
                            task["stage"] = "subs-lock"
                            if key in self._subs:
                                self._touch_sub_locked(self._subs[key])
                                task["event"].set()
                                continue
                        task["stage"] = "get_quote"
                        quote = api.get_quote(task["symbol"])
                        task["stage"] = "get_kline_serial"
                        klines = api.get_kline_serial(task["symbol"], int(task["bar_seconds"]), data_length=int(task["data_length"]))
                        task["stage"] = "tick-reuse"
                        # 同品种换周期时，复用该品种已有订阅的逐笔数据（tick 与周期无关），
                        # 省掉重新订阅 1 万笔 + 重建分布的等待
                        ticks = None
                        for other_key, other_sub in self._subs.items():
                            if other_key.symbol == key.symbol and other_sub.get("ticks") is not None:
                                ticks = other_sub["ticks"]
                                break
                        target_len = max(30, int(task.get("data_length") or 0))
                        min_ready = min(TQ_SUB_MIN_READY_BARS, target_len)

                        def _sub_ready() -> bool:
                            # 新订阅刚创建时表里是占位行（时间为 NaT/0），只看行数会误判为“已到齐”。
                            # 但远月/通配合约的真实历史是写在占位行后面的（表头常残留几百行
                            # datetime=0），只看首行会永远判定未就绪、白等满整个等待上限并堵住
                            # 共享行情队列；这里统计“有效行数”（跳过 datetime<=0），有效行数
                            # 达到下限且首尾有效就算就绪，缺口交给增量继续补齐。
                            valid_cnt, first_ms, last_ms = _kline_valid_stats(klines)
                            if valid_cnt < min_ready:
                                return False
                            return first_ms > 0 and last_ms > 0

                        if not _sub_ready():
                            # 新订阅后 tqsdk 需要把这条 K 线链路的历史补齐。这里就在行情线程里
                            # 用短 wait_update 推进，每轮都用“有效行数达下限 + 首尾时间有效”判定，
                            # 一旦够画图立刻返回，不做固定时长等待；期间被取消也立刻退出。
                            _deadline = time.time() + max(0.8, float(TQ_SUB_READY_WAIT_SEC))
                            while time.time() < _deadline and not _sub_ready() and not task.get("cancel"):
                                api.wait_update(deadline=time.time() + 0.3)
                        task["stage"] = "ready"
                        if task.get("cancel"):
                            # 已超时：丢弃结果，不写入订阅池，避免超时任务残留堆积
                            task["error"] = "cancelled"
                            continue
                        now = time.time()
                        sub = {
                            "quote": quote,
                            "klines": klines,
                            "ticks": ticks,
                            "tick_pending": ticks is None,
                            "tick_next_try_at": (now + float(TQ_TICK_SUB_DELAY_SEC)) if ticks is None else 0.0,
                            "tick_seed_done": 0,
                            "data_length": int(task["data_length"]),
                            "created_at": now,
                            "last_access_at": now,
                            "last_emit_open_ms": 0,
                            "last_emit_close": None,
                            "last_emit_high": None,
                            "last_emit_low": None,
                            "last_emit_vol": None,
                            "last_emit_oi": None,
                            "last_emit_last_price": None,
                            "last_emit_bid_price1": None,
                            "last_emit_ask_price1": None,
                            "last_emit_bid_volume1": None,
                            "last_emit_ask_volume1": None,
                            "tick_last_oi": None,
                        }
                        with self._lock:
                            if task.get("cancel"):
                                task["error"] = "cancelled"
                            else:
                                self._subs[key] = sub
                                task["stage"] = "registered"
                    except Exception as exc:
                        task["error"] = str(exc)
                    finally:
                        try:
                            task["event"].set()
                            self._last_busy_at = time.time()
                        except Exception:
                            pass
                elif isinstance(task, dict) and task.get("type") == "wait":
                    # 预热/等待型任务：只推进一次行情循环，让新订阅的数据链路完成握手
                    try:
                        api = self.api
                        if api:
                            api.wait_update(deadline=time.time() + float(task.get("timeout", 0.5)))
                    except Exception:
                        pass
            # 正常跑行情循环
            try:
                if self._rebuild_requested:
                    self._rebuild_api_in_thread()
                api = self.api
                if not api:
                    time.sleep(0.2)
                    continue
                _tl = time.time()
                # 循环内也做节流淘汰/削峰：队列长时间有积压时也能推进淘汰，不会等到清空才做
                try:
                    self._maybe_prune_in_thread()
                    self._maybe_shed_queue()
                except Exception:
                    pass
                # 无积压时同步 pending tick 可能很耗时：先用短超时 wait_update 推进行情，
                # 但队列里一有任务就立刻让出（不白等 1s），避免切品种时每次排队白丢 1 秒。
                _wait_sec = 0.25
                try:
                    if self._tasks.qsize() > 0:
                        _wait_sec = 0.01
                except Exception:
                    pass
                # 主循环 wait_update 用短超时：tqsdk 会把 wait_update 硬等到 deadline 才返回，
                # 之前固定 1.0s 会让我们在每轮任务之间白等满整秒，是“切几个品种后越来越慢”的主因。
                api.wait_update(deadline=time.time() + _wait_sec)
                self._last_loop = time.time() - _tl
                try:
                    self._subscribe_pending_ticks_in_thread(api)
                except Exception:
                    pass
                try:
                    self._process_tick_updates_in_thread()
                except Exception:
                    pass
                self._maybe_prune_in_thread()
            except Exception:
                # 网络波动/认证失败时稍作退避，避免打满 CPU
                time.sleep(0.2)
                continue

        # 退出前释放资源
        try:
            if self.api:
                self.api.close()
        except Exception:
            pass
        self.api = None

    def iter_subscriptions(self):
        with self._lock:
            return list(self._subs.items())

    def cached_klines(self, symbol: str, bar_seconds: int):
        """已有订阅时直接返回缓存 K 线（不等待），没有订阅返回 None。"""
        key = SubKey(symbol=str(symbol), bar_seconds=int(bar_seconds))
        with self._lock:
            sub = self._subs.get(key)
            if not sub:
                return None
            self._touch_sub_locked(sub)
            return sub.get("klines"), sub.get("quote")

    def tick_delta_for_bars_REMOVED(self, symbol: str, bar_seconds: int, t_ms=None) -> Dict[int, float]:
        """Return tick-classified delta keyed by the requested bar open time in milliseconds."""
        key = SubKey(symbol=str(symbol), bar_seconds=int(bar_seconds))
        with self._lock:
            sub = self._subs.get(key)
            if not sub:
                return {}
            self._touch_sub_locked(sub)
            buckets = dict(sub.get("tick_delta_buckets") or {})
        if t_ms is None:
            return {int(tm): float(delta) for tm, delta in buckets.items()}
        wanted = {int(x) for x in (t_ms or [])}
        return {int(tm): float(delta) for tm, delta in buckets.items() if int(tm) in wanted}

    def latest_cvd_oscillator(self, key: SubKey, limit: int = 500) -> Optional[float]:
        with self._lock:
            sub = self._subs.get(key)
            if not sub:
                return None
            klines = sub.get("klines")
            tick_delta = dict(sub.get("tick_delta_buckets") or {})
        try:
            rows = klines.tail(max(220, int(limit))).iterrows()
        except Exception:
            return None
        bars = []
        for _, row in rows:
            bar = _row_to_bar(row, key.bar_seconds)
            if bar:
                bars.append(bar)
        if not bars:
            return None
        t_ms = [int(b["open_time_ms"]) for b in bars]
        candles = candles_from_ohlcv(
            t_ms,
            [b["open"] for b in bars],
            [b["high"] for b in bars],
            [b["low"] for b in bars],
            [b["close"] for b in bars],
            [b["volume"] for b in bars],
            key.bar_seconds,
        )
        estimated, _, _ = cvd_oscillator(candles, fast=34, slow=200)
        delta = [float(tick_delta.get(tm, estimated[i])) for i, tm in enumerate(t_ms)]
        _, _, osc = cvd_oscillator_from_delta(delta, fast=34, slow=200)
        return float(osc[-1]) if osc else None

    def price_side_profile(self, symbol: str, bar_seconds: int, max_bins: int = 400) -> Dict[str, object]:
        """返回逐价位主动买卖量分布（基于逐笔 tick 成交方向）。
        结构：{"bins": [{"price": float, "buy": float, "sell": float}, ...], "tick_count": int}
        bins 按价格升序。
        """
        key = SubKey(symbol=str(symbol), bar_seconds=int(bar_seconds))
        with self._lock:
            sub = self._subs.get(key)
            if not sub:
                return {"bins": [], "tick_count": 0, "diag": {"sub": False}}
            self._touch_sub_locked(sub)
            raw = dict(sub.get("tick_price_buckets") or {})
            ticks = sub.get("ticks")
            try:
                ticks_len = int(len(ticks)) if ticks is not None else 0
            except Exception:
                ticks_len = -1
            diag = {
                "sub": True,
                "has_ticks": ticks is not None,
                "ticks_len": ticks_len,
                "first_dt": int(sub.get("tick_first_datetime") or 0),
                "last_dt": int(sub.get("tick_last_datetime") or 0),
                "raw_buckets": len(raw),
            }
        if not raw:
            return {"bins": [], "tick_count": 0, "diag": diag}
        rows = []
        for pk, cell in raw.items():
            try:
                price = float(pk)
                buy = float(cell[0])
                sell = float(cell[1])
            except Exception:
                continue
            if not (math.isfinite(price) and math.isfinite(buy) and math.isfinite(sell)):
                continue
            if buy <= 0 and sell <= 0:
                continue
            rows.append((price, buy, sell))
        if not rows:
            return {"bins": [], "tick_count": 0}
        rows.sort(key=lambda x: x[0])
        # 如果分价过多，合并到等距价格桶，保证可视化不糊成一片
        if len(rows) > int(max_bins):
            lo = rows[0][0]
            hi = rows[-1][0]
            step = (hi - lo) / float(max_bins) if hi > lo else 0.0
            if step <= 0:
                rows = rows[: int(max_bins)]
            else:
                merged: Dict[int, list] = {}
                for price, buy, sell in rows:
                    idx = int((price - lo) / step)
                    if idx < 0:
                        idx = 0
                    elif idx >= int(max_bins):
                        idx = int(max_bins) - 1
                    cell = merged.get(idx)
                    if cell is None:
                        cell = [lo + step * (idx + 0.5), 0.0, 0.0]
                        merged[idx] = cell
                    cell[1] += buy
                    cell[2] += sell
                rows = [(c[0], c[1], c[2]) for _, c in sorted(merged.items())]
        bins = [{"price": round(p, 6), "buy": round(b, 4), "sell": round(s, 4)} for p, b, s in rows]
        return {
            "bins": bins,
            "tick_count": int(len(bins)),
            "start_ms": int(diag.get("first_dt") or 0),
            "end_ms": int(diag.get("last_dt") or 0),
        }

    def ensure_tick_subscription(self, symbol: str, data_length: int = 10000, *, background: bool = False) -> None:
        """为指定品种建立逐笔订阅（不依赖 K 线周期，使各周期共享同一份 tick 统计）。"""
        sym = str(symbol or "").strip()
        if not sym:
            raise ValueError("symbol empty")
        # tick 统计与 K 线周期无关，统一挂在 1m 订阅上，避免不同周期各建一份缓存
        key = SubKey(symbol=sym, bar_seconds=60)
        self.ensure(sym, 60, background=background)
        # ensure 后 tick 订阅可能还在 pending 队列，主循环会异步补齐；此处不阻塞
        with self._lock:
            sub = self._subs.get(key)
            if sub is not None:
                self._touch_sub_locked(sub)

    def compute_tick_profile(
        self,
        symbol: str,
        max_bins: int = 400,
        window_sec: int = 86400,
        metric: str = "volume",
    ) -> Dict[str, object]:
        """逐价位分布，支持三种口径（metric）：

        - "volume"（默认）：long/short = 主动买/主动卖成交量，数据充实，反映成交热度
        - "open"：long/short = 主动买/主动卖 & ΔOI>0 的累计开仓量（真持仓增量），更稀疏
        - "split"：额外返回开仓/平仓分解，供前端三层着色：
            openLong/openShort = ΔOI>0 的开仓量（多头新开 / 空头新开）
            closeBuy/closeSell = ΔOI<0 的平仓量（主动买平空 / 主动卖平多）
          此时 long/short 仍为成交量口径。

        net = long - short；window_sec>0 时只统计最近 window_sec 秒内有成交的价位。
        结果按 (symbol, max_bins, window_sec, metric) 缓存；仅当 tick 有新增
        （tick_last_datetime 变化）时才重算，避免前端 5s 轮询反复做全量分桶。
        """
        sym = str(symbol or "").strip()
        metric_l = str(metric or "volume").strip().lower()
        use_open = metric_l == "open"
        use_split = metric_l == "split"
        # 成交量口径取 cell[0]/cell[1]，开仓口径取 cell[3]/cell[4]
        li = 3 if use_open else 0
        si = 4 if use_open else 1
        ck = f"{sym}|{int(max_bins)}|{int(window_sec)}|{metric_l}"
        with self._lock:
            # 优先用 1m 订阅上的共享 tick 统计
            sub = self._subs.get(SubKey(symbol=sym, bar_seconds=60))
            if sub is None or sub.get("ticks") is None:
                cands = [(k, s) for k, s in self._subs.items() if k.symbol == sym and s.get("ticks") is not None]
                sub = cands[0][1] if cands else None
            if sub is None:
                return {"bins": [], "tick_count": 0, "diag": {"sub": False}}
            # 自愈：订阅存在但 tick 仍未补齐（例如首轮补订阅失败）时，重新标记 pending 让主循环重试
            if sub.get("ticks") is None and not sub.get("tick_pending"):
                sub["tick_pending"] = True
            self._touch_sub_locked(sub)
            last_dt_raw = int(sub.get("tick_last_datetime") or 0)
            cached = self._tick_profile_cache.get(ck)
            # tick 时间戳未变化 → 直接复用上次结果（这是最主要的加速路径）
            if cached is not None and int(cached.get("last_dt") or 0) == last_dt_raw:
                return cached["result"]
            raw_ref = sub.get("tick_price_buckets")
            oi_buckets_ref = sub.get("tick_oi_buckets")
            ticks = sub.get("ticks")
            tick_pending = sub.get("tick_pending") is True
            try:
                ticks_len = int(len(ticks)) if ticks is not None else 0
            except Exception:
                ticks_len = -1
            diag = {
                "sub": True,
                "has_ticks": ticks is not None,
                "ticks_len": ticks_len,
                "first_dt": int(sub.get("tick_first_datetime") or 0),
                "last_dt": last_dt_raw,
                "raw_buckets": len(raw_ref or {}),
                "tick_diag": dict(sub.get("tick_diag") or {}),
            }
        # 锁外再拷贝，避免在持有全局锁时做 4000 项深拷贝，阻塞行情线程
        raw = {}
        if isinstance(raw_ref, dict):
            for pk, cell in list(raw_ref.items()):
                raw[pk] = list(cell)
        # 逐 K 线 tick 持仓变化快照（量很小，直接浅拷贝）
        oi_bars = {}
        if isinstance(oi_buckets_ref, dict):
            for tm, ob in list(oi_buckets_ref.items()):
                try:
                    vals = [float(x) for x in ob[:6]]
                    # 兼容旧缓存/旧快照里的两路数据：缺的四路补 0，前端按长度识别
                    while len(vals) < 6:
                        vals.append(0.0)
                    oi_bars[int(tm)] = vals
                except Exception:
                    continue
        if not raw:
            return {"bins": [], "tick_count": 0, "diag": diag, "pending": tick_pending, "oi_bars": oi_bars}
        last_dt = int(diag.get("last_dt") or 0)
        cut_ms = (last_dt - int(window_sec) * 1000) if (window_sec and last_dt > 0) else 0
        rows = []
        for pk, cell in raw.items():
            try:
                price = float(pk)
                long_qty = float(cell[li]) if len(cell) > li else 0.0
                short_qty = float(cell[si]) if len(cell) > si else 0.0
                seen = int(cell[2] or 0) if len(cell) > 2 else 0
                open_long = float(cell[3]) if len(cell) > 3 else 0.0
                open_short = float(cell[4]) if len(cell) > 4 else 0.0
                close_buy = float(cell[5]) if len(cell) > 5 else 0.0
                close_sell = float(cell[6]) if len(cell) > 6 else 0.0
            except Exception:
                continue
            if not (math.isfinite(price) and math.isfinite(long_qty) and math.isfinite(short_qty)):
                continue
            extras = (open_long, open_short, close_buy, close_sell) if use_split else (0.0, 0.0, 0.0, 0.0)
            if long_qty <= 0 and short_qty <= 0 and sum(extras) <= 0:
                continue
            # 按时间窗过滤（tick 统计累计的是最近 1 万笔，窗口用于统一“最近 N 小时”口径）
            if cut_ms > 0 and 0 < seen < cut_ms:
                continue
            rows.append((price, long_qty, short_qty) + extras)
        if not rows:
            empty = {"bins": [], "tick_count": 0, "diag": diag, "oi_bars": oi_bars}
            with self._lock:
                self._tick_profile_cache[ck] = {"last_dt": last_dt_raw, "result": empty}
            return empty
        rows.sort(key=lambda x: x[0])
        # 如果分价过多，合并到等距价格桶，保证可视化不糊成一片
        if len(rows) > int(max_bins):
            lo = rows[0][0]
            hi = rows[-1][0]
            step = (hi - lo) / float(max_bins) if hi > lo else 0.0
            if step <= 0:
                rows = rows[: int(max_bins)]
            else:
                merged: Dict[int, list] = {}
                for row in rows:
                    price = row[0]
                    idx = int((price - lo) / step)
                    if idx < 0:
                        idx = 0
                    elif idx >= int(max_bins):
                        idx = int(max_bins) - 1
                    cell = merged.get(idx)
                    if cell is None:
                        cell = [lo + step * (idx + 0.5), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
                        merged[idx] = cell
                    for j in range(1, 7):
                        cell[j] += row[j] if j < len(row) else 0.0
                rows = [(c[0], c[1], c[2], c[3], c[4], c[5], c[6]) for _, c in sorted(merged.items())]
        if use_split:
            bins = [
                {
                    "price": round(r[0], 6),
                    "long": round(r[1], 4),
                    "short": round(r[2], 4),
                    "net": round(r[1] - r[2], 4),
                    "openLong": round(r[3], 4),
                    "openShort": round(r[4], 4),
                    "closeBuy": round(r[5], 4),
                    "closeSell": round(r[6], 4),
                }
                for r in rows
            ]
        else:
            bins = [
                {"price": round(r[0], 6), "long": round(r[1], 4), "short": round(r[2], 4), "net": round(r[1] - r[2], 4)}
                for r in rows
            ]
        result = {
            "bins": bins,
            "tick_count": int(len(bins)),
            "start_ms": int((cut_ms if cut_ms > 0 else (diag.get("first_dt") or 0)) or 0),
            "end_ms": int(diag.get("last_dt") or 0),
            "oi_bars": oi_bars,
        }
        with self._lock:
            # 只保留最近若干个 key，避免订阅频繁切换时缓存无限增长
            self._tick_profile_cache[ck] = {"last_dt": last_dt_raw, "result": result}
            while len(self._tick_profile_cache) > 16:
                self._tick_profile_cache.pop(next(iter(self._tick_profile_cache)), None)
        return result

    def _subscribe_pending_ticks_in_thread(self, api) -> None:
        """为标记了 tick_pending 的订阅补订阅逐笔数据（延迟订阅，避免阻塞 K 线初始加载）。

        要点：
        - get_tick_serial 在行情线程里是同步阻塞操作（实测单次 2~3s，拉 1 万笔）。
          这里**每轮最多补一个**，并且两次拉取之间至少间隔 TQ_TICK_SUB_MIN_INTERVAL_SEC，
          避免连续切换几个品种时每轮主循环都掉进同步阻塞、让后面的订阅排队越拖越长。
        - 新建订阅的 tick 先延迟 TQ_TICK_SUB_DELAY_SEC 再拉，确保本次 ensure 早已返回。
        """
        now = time.time()
        # 只有在“队列已清空且短时间内没有新的在途订阅”时才拉 tick：get_tick_serial 是同步
        # 阻塞 2~3s 的大操作，拉完后紧接着又来一个 ensure 就会被它挡在队列里，造成“切几个
        # 品种后越来越慢”。所以先看队列深度与在途任务，确认没人排队再拉。
        try:
            if self._tasks.qsize() > 0:
                self._tick_defer_since = now
                return
            with self._lock:
                inflight_n = len(self._inflight)
            if inflight_n > 0:
                self._tick_defer_since = now
                return
            # 刚有任务完成时 qsize/inflight 都可能瞬间为 0，紧接着下一个 ensure 入队；
            # 这里要求自上次队列非空起至少静止一小段时间，才落定拉 tick。
            last_busy = float(getattr(self, "_last_busy_at", 0.0) or 0.0)
            if (now - last_busy) < float(TQ_TICK_SUB_IDLE_GAP_SEC):
                return
            self._last_busy_at = 0.0
        except Exception:
            pass
        with self._lock:
            last_tick_at = float(getattr(self, "_last_tick_sub_at", 0.0) or 0.0)
            if (now - last_tick_at) < float(TQ_TICK_SUB_MIN_INTERVAL_SEC):
                return
            pending = [
                (k, s) for k, s in self._subs.items()
                if s.get("tick_pending") and s.get("ticks") is None
                and float(s.get("tick_next_try_at") or 0.0) <= now
            ]
        if not pending:
            try:
                self._tick_defer_since = 0.0
            except Exception:
                pass
            return
        # 只在队列确实积压且刚过允许窗口时才推；清理 defer 标记后正常拉取
        try:
            self._tick_defer_since = 0.0
        except Exception:
            pass
        # 只处理一个，其余留到下一轮（等间隔后）再补，怕把行情线程一次钉死几秒
        key, sub = pending[0]
        self._last_tick_sub_at = time.time()
        try:
            # tick 历史上限约 10000 条（TqSdk 封顶），单独请求，不跟随 K 线 data_length
            ticks = api.get_tick_serial(key.symbol, data_length=10000)
            with self._lock:
                live = self._subs.get(key)
                if live is not None:
                    live["ticks"] = ticks
                    live["tick_pending"] = False
        except Exception:
            # 订阅失败不影响 K 线主功能；保留 tick_pending 并指数退避，
            # 避免每轮循环都重复拉 1 万笔（会持续占用行情线程）
            try:
                with self._lock:
                    live = self._subs.get(key)
                    if live is not None:
                        n = int(live.get("tick_retry") or 0) + 1
                        live["tick_retry"] = n
                        # 2s, 4s, 8s ... 最多 30s 后再试
                        live["tick_next_try_at"] = time.time() + min(30.0, 2.0 ** min(n, 4))
            except Exception:
                pass

    def _process_tick_updates_in_thread(self) -> None:
        with self._lock:
            items = list(self._subs.items())
        for key, sub in items:
            ticks = sub.get("ticks")
            if ticks is None:
                continue
            last_dt = int(sub.get("tick_last_datetime") or 0)
            # 首次补历史分批消化：用游标 tick_seed_done 记录已处理到的行数，
            # 每轮最多处理 SEED_BATCH 行，余量留给后续轮次，避免阻塞主行情线程（表现为“卡住”）
            seed_done = int(sub.get("tick_seed_done") if sub.get("tick_seed_done") is not None else 0)
            seeding = seed_done >= 0
            SEED_BATCH = 2500
            try:
                total = len(ticks)
            except Exception:
                continue
            if seeding and seed_done < total:
                # 补历史阶段：只处理 [seed_done, seed_done+SEED_BATCH) 这一段（按时间顺序向前推进）
                start_idx = seed_done
                end_idx = min(total, seed_done + SEED_BATCH)
            else:
                # 历史补完（或游标已到末尾）：只增量扫描移动尾部
                start_idx = max(0, total - 512)
                end_idx = total
                if seeding:
                    seeding = False
                    seed_done = -1
            if end_idx <= start_idx:
                continue
            try:
                # 只截取本轮需要处理的片段再转成列表并按下标遍历，
                # 避免每轮都对整张万行表做全量 Python 转换
                seg = ticks.iloc[start_idx:end_idx]
                dt_list = list(seg["datetime"])
                vol_list = list(seg["volume"])
                price_list = list(seg["last_price"])
                bid_list = list(seg["bid_price1"]) if "bid_price1" in seg.columns else [None] * len(dt_list)
                ask_list = list(seg["ask_price1"]) if "ask_price1" in seg.columns else [None] * len(dt_list)
                oi_list = list(seg["open_interest"]) if "open_interest" in seg.columns else [None] * len(dt_list)
                n = min(len(dt_list), len(vol_list), len(price_list), len(bid_list), len(ask_list), len(oi_list))
            except Exception:
                continue
            if n <= 0:
                continue
            last_volume = sub.get("tick_last_volume")
            last_price = sub.get("tick_last_price")
            last_side = int(sub.get("tick_last_side") or 0)
            last_oi = sub.get("tick_last_oi")
            first_dt = int(sub.get("tick_first_datetime") or 0)
            buckets = sub.get("tick_delta_buckets")
            if not isinstance(buckets, dict):
                buckets = {}
            # 逐价位持仓分布（真持仓）：key=成交价，value=[多头开仓量, 空头开仓量, 最新成交时间ms]
            # 仅统计“开仓”成交：主动买 + ΔOI>0 → 多头开仓；主动卖 + ΔOI>0 → 空头开仓；
            # ΔOI<=0 为平仓（主动买平空 / 主动卖平多），不属于新增持仓，不计入。
            price_buckets = sub.get("tick_price_buckets")
            if not isinstance(price_buckets, dict):
                price_buckets = {}
            # 逐 K 线持仓变化（tick 口径）：key=bar 起始时间ms，value=[累计增仓量, 累计减仓量]
            # 用于“总持仓变化柱”按 bar 统计真实开/平仓，比 K 线 ΔOI 差分更能区分开平对冲。
            oi_buckets = sub.get("tick_oi_buckets")
            if not isinstance(oi_buckets, dict):
                oi_buckets = {}
            # 诊断计数：用于排查“拉了一万笔却条数很少”是 tick 无 OI，还是真的开仓少
            stat = sub.get("tick_diag")
            if not isinstance(stat, dict):
                stat = {}
            stat.setdefault("scanned", 0)   # 实际检查过的 tick 笔数
            stat.setdefault("oi_ok", 0)     # open_interest 为有效数字的笔数
            stat.setdefault("oi_changed", 0)  # ΔOI != 0 的笔数
            stat.setdefault("open_like", 0)  # ΔOI > 0（新增持仓）的笔数
            for idx in range(0, n):
                dt_ms = _coerce_dt_ms(dt_list[idx])
                if dt_ms <= last_dt:
                    continue
                try:
                    volume = float(vol_list[idx])
                    price = float(price_list[idx])
                except Exception:
                    last_dt = max(last_dt, dt_ms)
                    continue
                if not (math.isfinite(volume) and math.isfinite(price)):
                    last_dt = max(last_dt, dt_ms)
                    continue
                try:
                    open_interest = float(oi_list[idx])
                except Exception:
                    open_interest = float("nan")
                if not math.isfinite(open_interest):
                    open_interest = last_oi if (last_oi is not None and math.isfinite(float(last_oi))) else float("nan")
                volume_delta = 0.0
                if last_volume is not None:
                    try:
                        volume_delta = float(volume) - float(last_volume)
                    except Exception:
                        volume_delta = 0.0
                oi_delta = 0.0
                if last_oi is not None:
                    try:
                        oi_delta = float(open_interest) - float(last_oi)
                    except Exception:
                        oi_delta = 0.0
                # A negative change means the exchange's cumulative volume counter reset.
                stat["scanned"] = int(stat["scanned"]) + 1
                if math.isfinite(open_interest):
                    stat["oi_ok"] = int(stat["oi_ok"]) + 1
                if oi_delta != 0:
                    stat["oi_changed"] = int(stat["oi_changed"]) + 1
                    if oi_delta > 0:
                        stat["open_like"] = int(stat["open_like"]) + 1
                if volume_delta > 0:
                    try:
                        bid = float(bid_list[idx])
                    except Exception:
                        bid = float("nan")
                    try:
                        ask = float(ask_list[idx])
                    except Exception:
                        ask = float("nan")
                    side = _classify_trade_side(price, bid, ask, last_price, last_side)
                    if side:
                        bucket_ms = (dt_ms // (int(key.bar_seconds) * 1000)) * (int(key.bar_seconds) * 1000)
                        buckets[bucket_ms] = float(buckets.get(bucket_ms, 0.0)) + float(side) * volume_delta
                        # 逐价位统计，四种量并存，供前端三层着色：
                        #   cell[0]/cell[1] = 主动买/主动卖成交量
                        #   cell[3]/cell[4] = 主动买/主动卖 & ΔOI>0 的开仓量（多头/空头新开）
                        #   cell[5]/cell[6] = 主动买/主动卖 & ΔOI<0 的平仓量（空头买平/多头卖平）
                        pk = _price_key(price)
                        cell = price_buckets.get(pk)
                        if cell is None:
                            cell = [0.0, 0.0, 0, 0.0, 0.0, 0.0, 0.0]
                            price_buckets[pk] = cell
                        else:
                            while len(cell) < 7:
                                cell.append(0.0)
                        if side > 0:
                            cell[0] += volume_delta
                        else:
                            cell[1] += volume_delta
                        if oi_delta > 0:
                            open_qty = volume_delta if volume_delta <= oi_delta else oi_delta
                            if side > 0:
                                cell[3] += open_qty
                            else:
                                cell[4] += open_qty
                        elif oi_delta < 0:
                            close_qty = volume_delta if volume_delta <= -oi_delta else -oi_delta
                            if side > 0:
                                cell[5] += close_qty  # 主动买平 → 空头平仓
                            else:
                                cell[6] += close_qty  # 主动卖平 → 多头平仓
                        # 逐 K 线持仓变化：按 bar 时间桶累计真实开/平仓量（tick 口径）
                        # [0]/[1] 保留旧口径（增仓量/减仓量），兼容既有前端与运行时缓存；
                        # [2..5] = 开多/开空/买平空/卖平多四路，供日内档按真实主导方降噪与背离预警。
                        ob = oi_buckets.get(bucket_ms)
                        if ob is None:
                            ob = [0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
                            oi_buckets[bucket_ms] = ob
                        while len(ob) < 6:
                            ob.append(0.0)
                        if oi_delta > 0:
                            ob[0] += open_qty
                            if side > 0:
                                ob[2] += open_qty   # 主动买开多
                            else:
                                ob[3] += open_qty   # 主动卖开空
                        elif oi_delta < 0:
                            ob[1] += close_qty
                            if side > 0:
                                ob[4] += close_qty  # 主动买平空（空头回补）
                            else:
                                ob[5] += close_qty  # 主动卖平多（多头离场）
                        if dt_ms > int(cell[2] or 0):
                            cell[2] = dt_ms
                        last_side = side
                        if first_dt <= 0 or dt_ms < first_dt:
                            first_dt = dt_ms
                last_dt = max(last_dt, dt_ms)
                last_volume = volume
                last_price = price
                if math.isfinite(open_interest):
                    last_oi = open_interest
            if len(buckets) > 6000:
                for old_key in sorted(buckets)[:-6000]:
                    buckets.pop(old_key, None)
            if len(oi_buckets) > 6000:
                for old_key in sorted(oi_buckets)[:-6000]:
                    oi_buckets.pop(old_key, None)
            # 价格桶过多时裁剪成交量最小的分位，避免内存无界增长
            if len(price_buckets) > 4000:
                for old_key in list(price_buckets.keys())[:-4000]:
                    price_buckets.pop(old_key, None)
            with self._lock:
                current = self._subs.get(key)
                if current is sub:
                    sub["tick_last_datetime"] = last_dt
                    sub["tick_last_volume"] = last_volume
                    sub["tick_last_price"] = last_price
                    sub["tick_last_side"] = last_side
                    sub["tick_last_oi"] = last_oi
                    sub["tick_first_datetime"] = first_dt
                    sub["tick_delta_buckets"] = buckets
                    sub["tick_oi_buckets"] = oi_buckets
                    sub["tick_price_buckets"] = price_buckets
                    sub["tick_diag"] = stat
                    # 推进历史补录游标：已完成分批补录则置 -1，转为增量模式
                    if seeding:
                        sub["tick_seed_done"] = end_idx if end_idx < total else -1
                    else:
                        sub["tick_seed_done"] = -1

    def stats(self) -> Dict[str, float]:
        now = time.time()
        with self._lock:
            ages = [
                max(0.0, now - float((sub or {}).get("last_access_at") or 0.0))
                for sub in self._subs.values()
            ]
            return {
                "subscription_count": int(len(self._subs)),
                "idle_ttl_sec": int(TQ_SUB_IDLE_TTL_SEC),
                "max_subscriptions": int(TQ_SUB_MAX_COUNT),
                "oldest_idle_sec": float(max(ages) if ages else 0.0),
            }

    def check_and_mark_changed(self, key: SubKey) -> Optional[Dict[str, float]]:
        with self._lock:
            sub = self._subs.get(key)
            if not sub:
                return None
            self._touch_sub_locked(sub)
            klines = sub["klines"]
        try:
            row = klines.iloc[-1]
        except Exception:
            return None
        bar = _row_to_bar(row, key.bar_seconds)
        if not bar:
            return None
        with self._lock:
            sub2 = self._subs.get(key)
            if not sub2:
                return None
            open_ms = int(bar["open_time_ms"])
            close = float(bar["close"])
            high = float(bar["high"])
            low = float(bar["low"])
            vol = float(bar["volume"])
            oi = float(bar.get("open_interest", float("nan")))
            try:
                prev_oi = float(sub2.get("last_emit_oi"))
            except Exception:
                prev_oi = float("nan")
            same_oi = (not math.isfinite(prev_oi) and not math.isfinite(oi)) or prev_oi == oi
            if int(sub2.get("last_emit_open_ms") or 0) == open_ms and float(sub2.get("last_emit_close") or close) == close:
                if float(sub2.get("last_emit_high") or high) == high and float(sub2.get("last_emit_low") or low) == low and float(sub2.get("last_emit_vol") or vol) == vol and same_oi:
                    return None
            sub2["last_emit_open_ms"] = open_ms
            sub2["last_emit_close"] = close
            sub2["last_emit_high"] = high
            sub2["last_emit_low"] = low
            sub2["last_emit_vol"] = vol
            sub2["last_emit_oi"] = oi if math.isfinite(oi) else None
        return bar

    def check_and_mark_quote_changed(self, key: SubKey) -> Optional[Dict[str, float]]:
        """返回盘口/最新价快照；只有发生变化才返回（否则 None）。"""
        with self._lock:
            sub = self._subs.get(key)
            if not sub:
                return None
            self._touch_sub_locked(sub)
            quote = sub.get("quote")
            if quote is None:
                return None
            snap = _quote_to_snapshot(quote)
            if not snap:
                return None

            def _same(a, b) -> bool:
                try:
                    fa = float(a)
                except Exception:
                    fa = float("nan")
                try:
                    fb = float(b)
                except Exception:
                    fb = float("nan")
                if (not math.isfinite(fa)) and (not math.isfinite(fb)):
                    return True
                return fa == fb

            if (
                _same(sub.get("last_emit_last_price"), snap.get("last_price"))
                and _same(sub.get("last_emit_bid_price1"), snap.get("bid_price1"))
                and _same(sub.get("last_emit_ask_price1"), snap.get("ask_price1"))
                and _same(sub.get("last_emit_bid_volume1"), snap.get("bid_volume1"))
                and _same(sub.get("last_emit_ask_volume1"), snap.get("ask_volume1"))
            ):
                return None

            sub["last_emit_last_price"] = snap.get("last_price")
            sub["last_emit_bid_price1"] = snap.get("bid_price1")
            sub["last_emit_ask_price1"] = snap.get("ask_price1")
            sub["last_emit_bid_volume1"] = snap.get("bid_volume1")
            sub["last_emit_ask_volume1"] = snap.get("ask_volume1")
            return dict(snap)

    def _touch_sub_locked(self, sub: Dict[str, object]) -> None:
        sub["last_access_at"] = time.time()

    def _maybe_prune_in_thread(self, force: bool = False, force_check: bool = False) -> None:
        now = time.time()
        if not force:
            if self._prune_in_progress:
                return
            if (not force_check) and (now - float(self._last_prune_check_at or 0.0)) < float(TQ_SUB_PRUNE_CHECK_MIN_SEC):
                return
            self._last_prune_check_at = now
            if (now - float(self._last_prune_at or 0.0)) < float(TQ_SUB_PRUNE_INTERVAL_SEC):
                return
        self._last_prune_at = now
        self._prune_in_progress = True
        try:
            removed = self._prune_subs_locked(now)
        finally:
            self._prune_in_progress = False
        # 淘汰订阅无需重建 api（下次 ensure 会重新订阅）；重建 api 会清空所有已订阅品种，
        # 导致同品种换周期、切回旧品种全部重新等待历史 K 线
        _ = removed

    def _prune_subs_locked(self, now: float) -> int:
        with self._lock:
            victims = []
            expire_before = float(now) - float(TQ_SUB_IDLE_TTL_SEC)
            for key, sub in list(self._subs.items()):
                last_access_at = float((sub or {}).get("last_access_at") or 0.0)
                if last_access_at > 0 and last_access_at < expire_before:
                    victims.append(key)

            overflow = len(self._subs) - len(victims) - int(TQ_SUB_MAX_COUNT)
            if overflow > 0:
                extra = [
                    key
                    for key, _ in sorted(
                        (
                            (key, float((sub or {}).get("last_access_at") or 0.0))
                            for key, sub in self._subs.items()
                            if key not in victims
                        ),
                        key=lambda kv: kv[1],
                    )[:overflow]
                ]
                victims.extend(extra)

            uniq_victims = []
            seen = set()
            for key in victims:
                if key in seen:
                    continue
                seen.add(key)
                uniq_victims.append(key)
            for key in uniq_victims:
                self._subs.pop(key, None)
            if uniq_victims:
                logger.info(
                    "prune subs removed=%d remain=%d idle_ttl=%ss max=%d",
                    len(uniq_victims),
                    len(self._subs),
                    TQ_SUB_IDLE_TTL_SEC,
                    TQ_SUB_MAX_COUNT,
                )
            return len(uniq_victims)

    def _maybe_shed_queue(self, force: bool = False) -> None:
        """队列积压时丢弃排队中的后台/预热任务，防止共享队列被灌爆。

        用户请求（background=False）受保护；被丢弃的任务标记 cancel 并在在途表同步清理，
        行情线程出队时直接跳过。仅在队列深度超过阈值（或 force 且队列非空）时生效。
        """
        q = self._tasks
        try:
            depth = q.qsize()
        except Exception:
            return
        threshold = 1 if force else int(TQ_QUEUE_SHED_THRESHOLD)
        if depth <= threshold:
            return
        victims = 0
        shed_tasks = []
        with q.mutex:
            keep_n = int(TQ_BG_SUB_KEEP_WHEN_CONGESTED)
            bg_seen = 0
            items = list(q.queue)
            q.queue.clear()
            keep = []
            # 从队尾（最新入队）往前扫：队尾的后台任务最先被丢弃，用户请求全部保留
            for item in reversed(items):
                if (
                    isinstance(item, dict)
                    and item.get("type") == "ensure"
                    and item.get("background")
                ):
                    bg_seen += 1
                    if bg_seen > keep_n:
                        item["cancel"] = True
                        item["error"] = "shed: 队列积压，后台订阅任务被丢弃"
                        shed_tasks.append(item)
                        victims += 1
                        continue
                keep.append(item)
            keep.reverse()
            q.queue.extend(keep)
            q.unfinished_tasks -= victims
            q.not_full.notify_all()
        if victims:
            with self._lock:
                for task in shed_tasks:
                    key = task.get("key")
                    if self._inflight.get(key) is task:
                        self._inflight.pop(key, None)
                    ev = task.get("event")
                    if isinstance(ev, threading.Event):
                        ev.set()
            logger.info("shed queued background ensures=%d depth=%d", victims, depth)

    def _rebuild_api_in_thread(self) -> None:
        with self._lock:
            self._rebuild_requested = False
            sub_items = [
                (
                    key,
                    {
                        "data_length": int((sub or {}).get("data_length") or 2000),
                        "created_at": float((sub or {}).get("created_at") or time.time()),
                        "last_access_at": float((sub or {}).get("last_access_at") or time.time()),
                        "last_emit_open_ms": int((sub or {}).get("last_emit_open_ms") or 0),
                        "last_emit_close": sub.get("last_emit_close"),
                        "last_emit_high": sub.get("last_emit_high"),
                        "last_emit_low": sub.get("last_emit_low"),
                        "last_emit_vol": sub.get("last_emit_vol"),
                        "last_emit_oi": sub.get("last_emit_oi"),
                        "last_emit_last_price": sub.get("last_emit_last_price"),
                        "last_emit_bid_price1": sub.get("last_emit_bid_price1"),
                        "last_emit_ask_price1": sub.get("last_emit_ask_price1"),
                        "last_emit_bid_volume1": sub.get("last_emit_bid_volume1"),
                        "last_emit_ask_volume1": sub.get("last_emit_ask_volume1"),
                        # tick 累计数据在 API 重建时保留，避免持仓分布闪断
                        "tick_price_buckets": sub.get("tick_price_buckets"),
                        "tick_delta_buckets": sub.get("tick_delta_buckets"),
                        "tick_oi_buckets": sub.get("tick_oi_buckets"),
                        "tick_first_datetime": int((sub or {}).get("tick_first_datetime") or 0),
                        "tick_last_datetime": int((sub or {}).get("tick_last_datetime") or 0),
                        "tick_last_volume": sub.get("tick_last_volume"),
                        "tick_last_price": sub.get("tick_last_price"),
                        "tick_last_side": sub.get("tick_last_side"),
                        "tick_last_oi": sub.get("tick_last_oi"),
                        "tick_pending": bool((sub or {}).get("tick_pending")),
                        "tick_seed_done": (sub or {}).get("tick_seed_done"),
                    },
                )
                for key, sub in self._subs.items()
            ]
        try:
            if self.api:
                self.api.close()
        except Exception:
            pass
        self.api = None
        if not sub_items:
            return
        api = self._ensure_api_in_thread()
        rebuilt: Dict[SubKey, Dict[str, object]] = {}
        for key, meta in sub_items:
            quote = api.get_quote(key.symbol)
            klines = api.get_kline_serial(key.symbol, int(key.bar_seconds), data_length=int(meta["data_length"]))
            rebuilt[key] = {
                "quote": quote,
                "klines": klines,
                "data_length": int(meta["data_length"]),
                "created_at": float(meta["created_at"]),
                "last_access_at": float(meta["last_access_at"]),
                "last_emit_open_ms": int(meta["last_emit_open_ms"]),
                "last_emit_close": meta["last_emit_close"],
                "last_emit_high": meta["last_emit_high"],
                "last_emit_low": meta["last_emit_low"],
                "last_emit_vol": meta["last_emit_vol"],
                "last_emit_oi": meta.get("last_emit_oi"),
                "last_emit_last_price": meta.get("last_emit_last_price"),
                "last_emit_bid_price1": meta.get("last_emit_bid_price1"),
                "last_emit_ask_price1": meta.get("last_emit_ask_price1"),
                "last_emit_bid_volume1": meta.get("last_emit_bid_volume1"),
                "last_emit_ask_volume1": meta.get("last_emit_ask_volume1"),
                # 还原 tick 累计数据（重建前快照），重建后继续在其上累加
                "tick_price_buckets": meta.get("tick_price_buckets"),
                "tick_delta_buckets": meta.get("tick_delta_buckets"),
                "tick_oi_buckets": meta.get("tick_oi_buckets"),
                "tick_first_datetime": int(meta.get("tick_first_datetime") or 0),
                "tick_last_datetime": int(meta.get("tick_last_datetime") or 0),
                "tick_last_volume": meta.get("tick_last_volume"),
                "tick_last_price": meta.get("tick_last_price"),
                "tick_last_side": meta.get("tick_last_side"),
                "tick_last_oi": meta.get("tick_last_oi"),
                # 重建后 ticks 对象需要重新订阅，统一标记 pending 让主循环补齐
                "tick_pending": True,
                # 已累计的历史保持不动，重订阅后只扫描新增尾部
                "tick_seed_done": int(meta.get("tick_seed_done") if meta.get("tick_seed_done") is not None else -1),
            }
        for _ in range(3):
            try:
                api.wait_update(deadline=time.time() + 0.35)
            except Exception:
                break
        with self._lock:
            self._subs = rebuilt
            # 重建后数据可能变化，清空分布缓存强制下次重算
            self._tick_profile_cache.clear()


def _kline_valid_stats(klines) -> Tuple[int, int, int]:
    """统计 K 线表中真正有效的数据行。

    新订阅的 K 线表会先按 data_length 填满占位行（datetime=0 / NaN，且
    dtype 可能是 float64 或 int64），真实历史随后从后部/前部逐步补齐。
    如果只看 ``len(klines)`` 会误把占位行当成已就绪；只看首行时间则会
    在占位行残留在表头（如 DCE.m2705 前 220 行 datetime=0）时永远判定
    未就绪，白等满整个等待上限。

    返回 (有效行数, 首个有效开盘时间 ms, 最后有效开盘时间 ms)。
    """
    try:
        col = klines["datetime"]
    except Exception:
        return 0, 0, 0
    try:
        n = int(len(col))
    except Exception:
        return 0, 0, 0
    if n <= 0:
        return 0, 0, 0
    # 常见情况：表头还有大量 datetime=0 占位行。用一次向量化筛选定位
    # 有效掩码并缓存索引，避免等待循环里每 0.3s 重复扫描整张表。
    try:
        import numpy as _np

        arr = col.to_numpy(dtype="float64", copy=False)
        if arr.size == n:
            mask = arr > 0
            cnt = int(_np.count_nonzero(mask))
            if cnt <= 0:
                return 0, 0, 0
            if cnt == n:
                return n, _coerce_dt_ms(arr[0]), _coerce_dt_ms(arr[n - 1])
            idx = _np.flatnonzero(mask)
            first = _coerce_dt_ms(arr[int(idx[0])])
            last = _coerce_dt_ms(arr[int(idx[-1])])
            return cnt, first, last
    except Exception:
        pass
    # numpy 不可用或列类型异常：逐段扫描，跳过 <=0 的占位行
    cnt = 0
    first = 0
    last = 0
    try:
        values = col.tolist()
    except Exception:
        values = [col.iloc[i] for i in range(n)]
    for v in values:
        ms = _coerce_dt_ms(v)
        if ms <= 0:
            continue
        cnt += 1
        if first <= 0:
            first = ms
        last = ms
    return cnt, first, last


def _kline_span_ms(klines) -> Tuple[int, int]:
    """返回 K 线表最早/最新一根有效开盘时间（毫秒）；取不到返回 (0, 0)。"""
    _cnt, first, last = _kline_valid_stats(klines)
    return first, last


def _coerce_dt_ms(v) -> int:
    try:
        x = int(v)
    except Exception:
        # tick 的 datetime 可能是字符串（如 "2024-01-01 09:00:00.500000"），需按本地时间解析
        s = str(v or "").strip()
        if not s:
            return 0
        try:
            import datetime as _dt

            for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
                try:
                    dt = _dt.datetime.strptime(s, fmt)
                    return int(dt.timestamp() * 1000)
                except ValueError:
                    continue
        except Exception:
            return 0
        return 0
    if x <= 0:
        return 0
    if x > 10_000_000_000_000:
        return x // 1_000_000
    if x > 10_000_000_000:
        return x
    return x * 1000


def _row_to_bar(row, bar_seconds: int) -> Optional[Dict[str, float]]:
    try:
        dt_ms = _coerce_dt_ms(row["datetime"])
        o = float(row["open"])
        h = float(row["high"])
        l = float(row["low"])
        c = float(row["close"])
        v = float(row["volume"])
    except Exception:
        return None
    try:
        oi = float(
            row["open_interest"]
            if row.get("open_interest") is not None
            else (row.get("open_oi") if row.get("open_oi") is not None else row.get("oi"))
        )
    except Exception:
        oi = float("nan")
    if dt_ms <= 0:
        return None
    if not (o == o and h == h and l == l and c == c and v == v):
        return None
    open_time_sec = int(dt_ms // 1000)
    close_time_ms = int(dt_ms + int(bar_seconds) * 1000)
    return {
        "time": float(open_time_sec),
        "open_time_ms": float(dt_ms),
        "close_time_ms": float(close_time_ms),
        "open": float(o),
        "high": float(h),
        "low": float(l),
        "close": float(c),
        "volume": float(v),
        "open_interest": float(oi) if math.isfinite(oi) else float("nan"),
    }


def _quote_to_snapshot(quote) -> Optional[Dict[str, float]]:
    """Extract the minimal quote fields used by the frontend order-book widget."""
    def _f(v):
        try:
            x = float(v)
            return x if math.isfinite(x) else float("nan")
        except Exception:
            return float("nan")

    snap = {
        "last_price": _f(getattr(quote, "last_price", float("nan"))),
        "bid_price1": _f(getattr(quote, "bid_price1", float("nan"))),
        "ask_price1": _f(getattr(quote, "ask_price1", float("nan"))),
        "bid_volume1": _f(getattr(quote, "bid_volume1", float("nan"))),
        "ask_volume1": _f(getattr(quote, "ask_volume1", float("nan"))),
    }
    # 至少要有 last_price 才认为有效（盘口字段偶尔为空）
    if not (math.isfinite(snap["last_price"]) and snap["last_price"] > 0):
        return None
    return snap
