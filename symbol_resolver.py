import math
import os
import re
import time
from contextlib import closing

from tq_proxy import TqApi, TqAuth


DEFAULT_EXCHANGES = ("CZCE", "DCE", "SHFE", "CFFEX", "INE", "GFEX")


def _current_auth():
    user = str(os.environ.get("TQ_USER", "") or "").strip()
    pwd = str(os.environ.get("TQ_PASS", "") or "").strip()
    if not user or not pwd:
        raise RuntimeError("缺少环境变量 TQ_USER / TQ_PASS，无法自动匹配交易所/主力合约。")
    return user, pwd


def _guess_product_id_from_raw(raw: str) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    if "." in s:
        s = s.split(".", 1)[1]
    m = re.match(r"^([a-zA-Z]+)", s)
    return (m.group(1) if m else "").strip()


def _product_try_ids(product: str):
    product_upper = str(product or "").strip().upper()
    if not product_upper:
        return []
    try_ids = [product_upper]
    product_lower = product_upper.lower()
    if product_lower != product_upper:
        try_ids.append(product_lower)
    return try_ids


def _underlying_tail(symbol: str) -> str:
    s = str(symbol or "").strip()
    return s.split(".", 1)[1] if "." in s else s


def _guess_product_from_symbol(symbol: str) -> str:
    tail = _underlying_tail(symbol)
    m = re.match(r"^([a-zA-Z]+)", tail)
    return (m.group(1) if m else "").strip().upper()


def _contract_month_key(symbol: str) -> int:
    tail = _underlying_tail(symbol)
    m = re.search(r"(\d{3,4})$", tail)
    if not m:
        return 999999
    try:
        return int(m.group(1))
    except Exception:
        return 999999


def _quote_metric(value) -> float:
    try:
        num = float(value)
    except Exception:
        return -1.0
    return num if math.isfinite(num) else -1.0


def _pick_secondary_candidate(api, symbols, primary_symbol: str) -> str:
    xs = [str(sym or "").strip() for sym in (symbols or []) if isinstance(sym, str) and "." in str(sym or "")]
    if not xs:
        return ""
    quotes = {sym: api.get_quote(sym) for sym in xs}
    deadline = time.time() + 2.5
    for _ in range(4):
        ready = False
        for q in quotes.values():
            oi = _quote_metric(getattr(q, "open_interest", None))
            vol = _quote_metric(getattr(q, "volume", None))
            if oi > 0 or vol > 0:
                ready = True
                break
        if ready or time.time() >= deadline:
            break
        try:
            api.wait_update(deadline=min(deadline, time.time() + 0.6))
        except Exception:
            break
    ranked = []
    primary_key = str(primary_symbol or "").strip().upper()
    for sym, q in quotes.items():
        key = sym.strip().upper()
        if not key or key == primary_key:
            continue
        oi = _quote_metric(getattr(q, "open_interest", None))
        vol = _quote_metric(getattr(q, "volume", None))
        amount = _quote_metric(getattr(q, "amount", None))
        ranked.append((oi, vol, amount, -_contract_month_key(sym), sym))
    if not ranked:
        return ""
    ranked.sort(reverse=True)
    return str(ranked[0][-1] or "").strip()


def resolve_main_underlying(*, exchange_id: str, raw: str):
    ex = str(exchange_id or "").strip().upper()
    if not ex:
        raise RuntimeError("缺少 exchange_id")
    product = _guess_product_id_from_raw(raw)
    if not product:
        raise RuntimeError("主力模式下请输入品种代码，例如 ap / m / IF。")
    product_upper = product.strip().upper()
    user, pwd = _current_auth()
    with closing(TqApi(auth=TqAuth(user, pwd), disable_print=True)) as api:
        for pid in _product_try_ids(product):
            try:
                if ex == "AUTO":
                    symbols = api.query_cont_quotes(product_id=pid)
                else:
                    symbols = api.query_cont_quotes(exchange_id=ex, product_id=pid)
            except Exception:
                symbols = []
            for sym in symbols or []:
                if isinstance(sym, str) and "." in sym:
                    return sym

        exchanges = [ex] if (ex and ex != "AUTO") else list(DEFAULT_EXCHANGES)
        for ex0 in exchanges:
            try:
                symbols = api.query_cont_quotes(exchange_id=str(ex0))
            except Exception:
                symbols = []
            for sym in symbols or []:
                if not isinstance(sym, str) or "." not in sym:
                    continue
                if _guess_product_from_symbol(sym) == product_upper:
                    return sym
    raise RuntimeError(f"未找到 {exchange_id}.{product} 对应的主力合约。")


def resolve_secondary_underlying(*, exchange_id: str, raw: str):
    ex = str(exchange_id or "").strip().upper()
    if not ex:
        raise RuntimeError("缺少 exchange_id")
    product = _guess_product_id_from_raw(raw)
    if not product:
        raise RuntimeError("次主力模式下请输入品种代码，例如 ap / m / IF。")
    primary = resolve_main_underlying(exchange_id=ex, raw=raw)
    exchanges = [ex] if (ex and ex != "AUTO") else list(DEFAULT_EXCHANGES)
    user, pwd = _current_auth()
    with closing(TqApi(auth=TqAuth(user, pwd), disable_print=True)) as api:
        for ex0 in exchanges:
            symbols = []
            for pid in _product_try_ids(product):
                try:
                    symbols = api.query_quotes(ins_class="FUTURE", exchange_id=ex0, product_id=pid, expired=False)
                except Exception:
                    symbols = []
                if symbols:
                    break
            secondary = _pick_secondary_candidate(api, symbols, primary)
            if secondary:
                return secondary
    raise RuntimeError(f"未找到 {exchange_id}.{product} 对应的次主力合约。")


def resolve_underlying(*, exchange_id: str, raw: str, expired: bool = False):
    ex = str(exchange_id or "").strip().upper()
    s = str(raw or "").strip()
    if not s:
        raise RuntimeError("缺少 raw")
    if "." in s and s.split(".", 1)[0]:
        ex2 = s.split(".", 1)[0].strip().upper()
        tail = s.split(".", 1)[1].strip()
        return f"{ex2}.{tail}"
    product = _guess_product_id_from_raw(s)
    if not product:
        raise RuntimeError("无法从输入中解析品种代码。")
    prefix = s.lower()
    exchanges = [ex] if (ex and ex != "AUTO") else list(DEFAULT_EXCHANGES)
    user, pwd = _current_auth()
    with closing(TqApi(auth=TqAuth(user, pwd), disable_print=True)) as api:
        for ex0 in exchanges:
            symbols = []
            for pid in _product_try_ids(product):
                try:
                    symbols = api.query_quotes(ins_class="FUTURE", exchange_id=ex0, product_id=pid, expired=bool(expired))
                except Exception:
                    symbols = []
                if symbols:
                    break
            for sym in symbols or []:
                if not isinstance(sym, str) or "." not in sym:
                    continue
                tail = sym.split(".", 1)[1]
                if tail.lower().startswith(prefix):
                    return sym
    raise RuntimeError("未能自动匹配到可用合约，请手动指定交易所或输入完整合约代码。")
