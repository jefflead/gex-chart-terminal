import sys as _sys
from pathlib import Path as _Path
_PROJECT_ROOT = _Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in _sys.path:
    _sys.path.insert(0, str(_PROJECT_ROOT))

import main


def test_auth_cookie_is_valid_for_less_than_24_hours(monkeypatch):
    monkeypatch.setenv("APP_PASSWORD", "test-password")
    monkeypatch.setattr(main.time, "time", lambda: 100_000)
    token = main._auth_token(100_000 - main.AUTH_COOKIE_MAX_AGE_SEC + 1)

    assert main._cookie_ok(token)


def test_auth_cookie_expires_after_24_hours(monkeypatch):
    monkeypatch.setenv("APP_PASSWORD", "test-password")
    monkeypatch.setattr(main.time, "time", lambda: 100_000)
    token = main._auth_token(100_000 - main.AUTH_COOKIE_MAX_AGE_SEC)

    assert not main._cookie_ok(token)


def test_auth_cookie_rejects_tampering(monkeypatch):
    monkeypatch.setenv("APP_PASSWORD", "test-password")
    monkeypatch.setattr(main.time, "time", lambda: 100_000)
    token = main._auth_token(99_999)

    assert not main._cookie_ok(f"{token}x")
