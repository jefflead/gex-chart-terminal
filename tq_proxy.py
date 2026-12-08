import os
import ssl
from urllib.parse import quote

import aiohttp
from tqsdk import TqApi as BaseTqApi
from tqsdk import TqAuth


def _env(name: str) -> str:
    return str(os.environ.get(name, "") or "").strip()


_CERT_CACHE = {}
_ORIG_LOAD_VERIFY_LOCATIONS = ssl.SSLContext.load_verify_locations
_SSL_PATCHED = False


def _fast_load_verify_locations(self, cafile=None, capath=None, cadata=None):
    """Windows 下按文件路径加载 CA 极慢（数秒），改为读入内容走 cadata 通道（约 50ms）。

    tqsdk/requests/urllib3 每次新建连接都会走这里，补丁后建连时间大幅缩短。
    """
    if cafile and not capath and not cadata:
        text = _CERT_CACHE.get(cafile)
        if text is None:
            try:
                with open(cafile, "r", encoding="utf-8") as fh:
                    text = fh.read()
            except Exception:
                return _ORIG_LOAD_VERIFY_LOCATIONS(self, cafile=cafile, capath=capath, cadata=cadata)
            _CERT_CACHE[cafile] = text
        return _ORIG_LOAD_VERIFY_LOCATIONS(self, cafile=None, capath=None, cadata=text)
    return _ORIG_LOAD_VERIFY_LOCATIONS(self, cafile=cafile, capath=capath, cadata=cadata)


def patch_ssl_cert_loading() -> None:
    global _SSL_PATCHED
    if _SSL_PATCHED:
        return
    ssl.SSLContext.load_verify_locations = _fast_load_verify_locations
    _SSL_PATCHED = True


patch_ssl_cert_loading()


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
