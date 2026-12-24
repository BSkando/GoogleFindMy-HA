# tests/test_token_cache_file_mode.py
"""The per-entry Store file is readable by its owner only."""

from __future__ import annotations

import errno
import logging
import os
import stat
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from custom_components.googlefindmy.Auth import token_cache
from custom_components.googlefindmy.Auth.token_cache import TokenCache

pytestmark = pytest.mark.asyncio

_SECRET = "aas_et/not-a-real-token"


class _Hass:
    loop = object()
    in_executor = False

    async def async_add_executor_job(self, func: Callable[..., Any], *args: Any) -> Any:
        _Hass.in_executor = True
        try:
            return func(*args)
        finally:
            _Hass.in_executor = False


def _install_store(monkeypatch: pytest.MonkeyPatch, path: str | None) -> dict[str, Any]:
    """Replace the Store by a double at ``path``; return what it observed."""
    seen: dict[str, Any] = {}

    class _Store:
        def __init__(self, *_args: Any, **kwargs: Any) -> None:
            seen["kwargs"] = kwargs
            if path is not None:
                self.path = path

        async def async_load(self) -> dict[str, Any]:
            if path is not None and os.path.exists(path):
                seen["mode_at_load"] = stat.S_IMODE(os.stat(path).st_mode)
            return {"aas_token": _SECRET}

    monkeypatch.setattr(token_cache, "Store", _Store)
    return seen


@pytest.fixture(autouse=True)
def _reset_reported_paths() -> Iterator[None]:
    token_cache._MODE_WARNED_PATHS.clear()
    yield
    token_cache._MODE_WARNED_PATHS.clear()


@pytest.fixture
def old_file(tmp_path: Path) -> Path:
    path = tmp_path / "googlefindmy_secrets_entry"
    path.write_text(_SECRET, encoding="utf-8")
    path.chmod(0o644)
    return path


async def test_store_is_private(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _install_store(monkeypatch, None)
    await TokenCache.create(_Hass(), "entry")  # type: ignore[arg-type]
    assert seen["kwargs"].get("private") is True


@pytest.mark.parametrize("old_mode", [0o644, 0o640, 0o604])
async def test_old_file_is_restricted_before_the_load(
    monkeypatch: pytest.MonkeyPatch, old_file: Path, old_mode: int
) -> None:
    old_file.chmod(old_mode)
    seen = _install_store(monkeypatch, str(old_file))
    in_executor: list[bool] = []

    def _chmod(path: str, mode: int) -> None:
        in_executor.append(_Hass.in_executor)
        _real_chmod(path, mode)

    monkeypatch.setattr(token_cache.os, "chmod", _chmod)
    await TokenCache.create(_Hass(), "entry")  # type: ignore[arg-type]
    assert seen["mode_at_load"] == 0o600
    assert in_executor == [True]
    assert old_file.read_text(encoding="utf-8") == _SECRET


async def test_restricted_file_is_left_alone(
    monkeypatch: pytest.MonkeyPatch, old_file: Path, caplog: pytest.LogCaptureFixture
) -> None:
    old_file.chmod(0o600)
    _install_store(monkeypatch, str(old_file))
    calls: list[str] = []
    monkeypatch.setattr(token_cache.os, "chmod", lambda path, _mode: calls.append(path))
    await TokenCache.create(_Hass(), "entry")  # type: ignore[arg-type]
    assert calls == []
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


async def test_unreadable_mode_still_loads_and_warns(
    monkeypatch: pytest.MonkeyPatch, old_file: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _install_store(monkeypatch, str(old_file))
    real_stat = os.stat

    def _stat(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
        if path == str(old_file):
            raise PermissionError("denied")
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(token_cache.os, "stat", _stat)
    cache = await TokenCache.create(_Hass(), "entry")  # type: ignore[arg-type]
    assert await cache.get("aas_token") == _SECRET
    assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 1


async def test_missing_file_is_silent(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _install_store(monkeypatch, str(tmp_path / "absent"))
    await TokenCache.create(_Hass(), "entry")  # type: ignore[arg-type]
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


_real_chmod = os.chmod


def _raise(*_args: Any, **_kwargs: Any) -> None:
    raise PermissionError("denied")


def _raise_read_only(*_args: Any, **_kwargs: Any) -> None:
    raise OSError(errno.EROFS, "denied")


def _chmod_keeps_group(path: str, _mode: int) -> None:
    _real_chmod(path, 0o640)


@pytest.mark.parametrize(
    "chmod",
    [_raise, _raise_read_only, _chmod_keeps_group, lambda *_a, **_k: None],
)
async def test_unrestricted_file_still_loads_and_warns_once(
    monkeypatch: pytest.MonkeyPatch,
    old_file: Path,
    caplog: pytest.LogCaptureFixture,
    chmod: Callable[..., None],
) -> None:
    _install_store(monkeypatch, str(old_file))
    monkeypatch.setattr(token_cache.os, "chmod", chmod)
    for _ in range(2):
        cache = await TokenCache.create(_Hass(), "entry")  # type: ignore[arg-type]
        assert await cache.get("aas_token") == _SECRET
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    for remedy in ("owner", "file system"):
        assert remedy in warnings[0].getMessage()
    for private in (_SECRET, str(old_file), "denied"):
        assert private not in caplog.text

    second = old_file.with_name("googlefindmy_secrets_second")
    second.write_text(_SECRET, encoding="utf-8")
    _real_chmod(second, 0o644)
    _install_store(monkeypatch, str(second))
    await TokenCache.create(_Hass(), "second")  # type: ignore[arg-type]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2
