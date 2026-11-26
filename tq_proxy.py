import os
from urllib.parse import quote

import aiohttp
from tqsdk import TqApi as BaseTqApi
from tqsdk import TqAuth


def _env(name: str) -> str:
    return str(os.environ.get(name, "") or "").strip()


def get_outbound_proxy_url() -> str:
    for key in ("TQ_PROXY_URL", "OUTBOUND_PROXY", "ALL_PROXY", "HTTPS_PROXY", "HTTP_PROXY"):
        value = _env(key)
        if value:
            return value

    host = _env("TQ_PROXY_HOST")
    port = _env("TQ_PROXY_PORT")
    if not host or not port:
        return ""

    scheme = _env("TQ_PROXY_SCHEME") or "http"
    username = _env("TQ_PROXY_USERNAME")
    password = _env("TQ_PROXY_PASSWORD")
    auth = ""
    if username or password:
        if not username or not password:
            raise RuntimeError("代理认证需要同时提供 TQ_PROXY_USERNAME 和 TQ_PROXY_PASSWORD。")
        auth = f"{quote(username, safe='')}:{quote(password, safe='')}@"
    return f"{scheme}://{auth}{host}:{port}"


def configure_outbound_proxy() -> str:
    proxy_url = get_outbound_proxy_url()
    if not proxy_url:
        return ""
    for key in (
        "OUTBOUND_PROXY",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "WS_PROXY",
        "WSS_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "ws_proxy",
        "wss_proxy",
    ):
        os.environ[key] = proxy_url
    return proxy_url


class TqApi(BaseTqApi):
    def __init__(self, *args, **kwargs):
        configure_outbound_proxy()
        super().__init__(*args, **kwargs)

    @property
    def _http_session(self):
        if self._http_session_internal is None or self._http_session_internal.closed:
            configure_outbound_proxy()
            self._http_session_internal = aiohttp.ClientSession(headers=self._base_headers, trust_env=True)
        return self._http_session_internal
