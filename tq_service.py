import os
import queue
import threading
import time
import math
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from tq_proxy import TqApi, TqAuth


TQ_SUB_IDLE_TTL_SEC = max(60, int(os.environ.get("TQ_SUB_IDLE_TTL_SEC", "1800")))
TQ_SUB_MAX_COUNT = max(1, int(os.environ.get("TQ_SUB_MAX_COUNT", "24")))
TQ_SUB_PRUNE_INTERVAL_SEC = max(5, int(os.environ.get("TQ_SUB_PRUNE_INTERVAL_SEC", "30")))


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
        self._thread: Optional[threading.Thread] = None
        self._tasks: "queue.Queue[Optional[dict]]" = queue.Queue()
        self._running = False
        self._last_prune_at = 0.0
        self._rebuild_requested = False

    def close(self) -> None:
        with self._lock:
            self._running = False
            try:
                self._tasks.put(None)
            except Exception:
                pass
            thread = self._thread
        if thread and thread.is_alive():
            thread.join(timeout=3.0)
        try:
            if self.api:
                self.api.close()
        except Exception:
            pass

    def _ensure_thread(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._running = True
            self._thread = threading.Thread(target=self._run, name="tq-kline-service", daemon=True)
            self._thread.start()

    def ensure(self, symbol: str, bar_seconds: int, data_length: int = 2000) -> Tuple[object, object]:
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
        task = {
            "type": "ensure",
            "key": key,
            "symbol": sym,
            "bar_seconds": bs,
            "data_length": max(50, int(data_length)),
            "event": threading.Event(),
            "error": "",
        }
        self._tasks.put(task)
        # 等待订阅完成（不在调用线程里直接碰 TqApi，避免 event loop 冲突）
        if not task["event"].wait(timeout=25.0):
            raise TimeoutError(f"订阅超时：{sym} {bs}s")
        if task["error"]:
            raise RuntimeError(str(task["error"]))
        with self._lock:
            sub = self._subs.get(key)
            if not sub:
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
        if self.api:
            return self.api
        user = _env("TQ_USER")
        pwd = _env("TQ_PASS")
        if not (user and pwd):
            raise Exception("缺少 TQ_USER/TQ_PASS（快期账户）。请先在当前 PowerShell，或 gex-chart-terminal/.env 中配置后再启动/刷新。")
        auth = TqAuth(user, pwd)
        self.api = TqApi(auth=auth, disable_print=True)
        return self.api

    def _run(self) -> None:
        # 仅此线程允许调用 TqApi / wait_update，避免与 FastAPI 的 asyncio 事件循环冲突
        while True:
            with self._lock:
                running = bool(self._running)
            if not running:
                break
            # 先处理所有排队任务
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
                    try:
                        api = self._ensure_api_in_thread()
                        key: SubKey = task["key"]
                        with self._lock:
                            if key in self._subs:
                                self._touch_sub_locked(self._subs[key])
                                task["event"].set()
                                continue
                        quote = api.get_quote(task["symbol"])
                        klines = api.get_kline_serial(task["symbol"], int(task["bar_seconds"]), data_length=int(task["data_length"]))
                        now = time.time()
                        sub = {
                            "quote": quote,
                            "klines": klines,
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
                        }
                        with self._lock:
                            self._subs[key] = sub
                        # 预热：拿到足够历史 K 线就立即返回，避免每次新订阅固定等待约 2 秒
                        for _ in range(6):
                            try:
                                if len(klines) >= 30:
                                    break
                                api.wait_update(deadline=time.time() + 0.35)
                            except Exception:
                                break
                    except Exception as exc:
                        task["error"] = str(exc)
                    finally:
                        try:
                            task["event"].set()
                        except Exception:
                            pass
            # 正常跑行情循环
            try:
                if self._rebuild_requested:
                    self._rebuild_api_in_thread()
                api = self._ensure_api_in_thread()
                api.wait_update(deadline=time.time() + 1.0)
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

    def _process_tick_updates_in_thread(self) -> None:
        with self._lock:
            items = list(self._subs.items())
        for key, sub in items:
            ticks = sub.get("ticks")
            if ticks is None:
                continue
            last_dt = int(sub.get("tick_last_datetime") or 0)
            try:
                # The first pass seeds available history; later passes only inspect the moving tail.
                scan = ticks if last_dt <= 0 else ticks.tail(512)
                rows = scan.iterrows()
            except Exception:
                continue
            last_volume = sub.get("tick_last_volume")
            last_price = sub.get("tick_last_price")
            last_side = int(sub.get("tick_last_side") or 0)
            buckets = sub.get("tick_delta_buckets")
            if not isinstance(buckets, dict):
                buckets = {}
            for _, row in rows:
                dt_ms = _coerce_dt_ms(row.get("datetime"))
                if dt_ms <= last_dt:
                    continue
                try:
                    volume = float(row.get("volume"))
                    price = float(row.get("last_price"))
                except Exception:
                    last_dt = max(last_dt, dt_ms)
                    continue
                if not (math.isfinite(volume) and math.isfinite(price)):
                    last_dt = max(last_dt, dt_ms)
                    continue
                volume_delta = 0.0
                if last_volume is not None:
                    try:
                        volume_delta = float(volume) - float(last_volume)
                    except Exception:
                        volume_delta = 0.0
                # A negative change means the exchange's cumulative volume counter reset.
                if volume_delta > 0:
                    try:
                        bid = float(row.get("bid_price1"))
                    except Exception:
                        bid = float("nan")
                    try:
                        ask = float(row.get("ask_price1"))
                    except Exception:
                        ask = float("nan")
                    side = _classify_trade_side(price, bid, ask, last_price, last_side)
                    if side:
                        bucket_ms = (dt_ms // (int(key.bar_seconds) * 1000)) * (int(key.bar_seconds) * 1000)
                        buckets[bucket_ms] = float(buckets.get(bucket_ms, 0.0)) + float(side) * volume_delta
                        last_side = side
                last_dt = max(last_dt, dt_ms)
                last_volume = volume
                last_price = price
            if len(buckets) > 6000:
                for old_key in sorted(buckets)[:-6000]:
                    buckets.pop(old_key, None)
            with self._lock:
                current = self._subs.get(key)
                if current is sub:
                    sub["tick_last_datetime"] = last_dt
                    sub["tick_last_volume"] = last_volume
                    sub["tick_last_price"] = last_price
                    sub["tick_last_side"] = last_side
                    sub["tick_delta_buckets"] = buckets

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

    def _maybe_prune_in_thread(self) -> None:
        now = time.time()
        if (now - float(self._last_prune_at or 0.0)) < float(TQ_SUB_PRUNE_INTERVAL_SEC):
            return
        self._last_prune_at = now
        removed = self._prune_subs_locked(now)
        if removed > 0:
            self._rebuild_requested = True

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
            return len(uniq_victims)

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
            }
        for _ in range(3):
            try:
                api.wait_update(deadline=time.time() + 0.35)
            except Exception:
                break
        with self._lock:
            self._subs = rebuilt


def _coerce_dt_ms(v) -> int:
    try:
        x = int(v)
    except Exception:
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
