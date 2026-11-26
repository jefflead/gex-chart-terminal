import json
import os
import time
import urllib.error
import urllib.request
from typing import Tuple


def _env(name: str) -> str:
    return str(os.environ.get(name, "") or "").strip()


def post_json(url: str, payload: dict, timeout_sec: float = 6.0) -> Tuple[bool, str]:
    """Send JSON payload and return (ok, response_text).

    Uses urllib (stdlib) to avoid extra dependencies. HTTP(S)_PROXY env vars are respected.
    """
    target = str(url or "").strip()
    if not target:
        return False, "empty url"
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        target,
        data=data,
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": "gex-chart-terminal/feishu-webhook",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=float(timeout_sec)) as resp:
            raw = resp.read()
            text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
            code = int(getattr(resp, "status", 200) or 200)
            return 200 <= code < 300, text
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            body = ""
        return False, f"HTTPError {getattr(exc, 'code', '')}: {body or str(exc)}"
    except Exception as exc:
        return False, str(exc)


def send_text(url: str, text: str, timeout_sec: float = 6.0, retries: int = 2) -> Tuple[bool, str]:
    """Send a plain-text message to Feishu bot webhook.

    Docs: https://open.feishu.cn/document/client-docs/bot-v3/add-custom-bot
    """
    message = str(text or "").strip()
    if not message:
        return False, "empty text"
    payload = {"msg_type": "text", "content": {"text": message}}
    last = ""
    for attempt in range(max(1, int(retries) + 1)):
        ok, resp = post_json(url, payload, timeout_sec=timeout_sec)
        last = resp
        if ok:
            return True, resp
        # 简单退避，避免瞬时网络抖动导致连续失败
        time.sleep(0.35 * (attempt + 1))
    return False, last


def send_card(url: str, card: dict, timeout_sec: float = 6.0, retries: int = 2) -> Tuple[bool, str]:
    """Send a static interactive card to Feishu custom bot webhook."""
    if not isinstance(card, dict) or not card:
        return False, "empty card"
    payload = {"msg_type": "interactive", "card": card}
    last = ""
    for attempt in range(max(1, int(retries) + 1)):
        ok, resp = post_json(url, payload, timeout_sec=timeout_sec)
        last = resp
        if ok:
            return True, resp
        time.sleep(0.35 * (attempt + 1))
    return False, last


if __name__ == "__main__":
    webhook = _env("FEISHU_WEBHOOK_URL")
    if not webhook:
        raise SystemExit("missing FEISHU_WEBHOOK_URL")
    ok, resp = send_text(webhook, "【GEX Terminal】Feishu Webhook 自检：发送成功表示通知链路正常")
    print("ok=" + str(ok))
    print(resp)
