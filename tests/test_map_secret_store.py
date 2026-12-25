# tests/test_map_secret_store.py
"""The installation secret of the map links, against Home Assistant's own store.

The tests read and write real files below ``tmp_path`` through the real
``Store``, because the rules under test are about what that class does with a
missing, unreadable or foreign file. The exception is the concurrency test,
which replaces load and save to control when each setup is suspended; it pins
the lock, not the file access. The one rule behind them all: a fault may
refuse map links, but it must never replace the secret, which would silently
revoke every link.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import stat
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from tests.helpers.config_entries_stub import make_config_entry

_MODULE = "custom_components.googlefindmy.map_access"
_KEY = "googlefindmy_map_secret"
_SECRET_HEX = "5a" * 32


@pytest.fixture
def map_access(
    use_real_homeassistant_modules: None, monkeypatch: pytest.MonkeyPatch
) -> ModuleType:
    """Import the module afresh, bound to the real ``Store``."""

    package = importlib.import_module("custom_components.googlefindmy")
    monkeypatch.setattr(package, "map_access", None, raising=False)
    monkeypatch.delitem(sys.modules, _MODULE, raising=False)
    module = importlib.import_module(_MODULE)
    monkeypatch.setitem(sys.modules, _MODULE, sys.modules.pop(_MODULE))
    # Positive control: not the stub of conftest.py.
    assert module.Store.__module__ == "homeassistant.helpers.storage"
    return module


def _hass(tmp_path: Path) -> Any:
    from homeassistant.core import HomeAssistant  # noqa: PLC0415

    return HomeAssistant(str(tmp_path))


def _file(tmp_path: Path) -> Path:
    return tmp_path / ".storage" / _KEY


def _write(tmp_path: Path, text: str) -> None:
    _file(tmp_path).parent.mkdir(exist_ok=True)
    _file(tmp_path).write_text(text, encoding="utf-8")


def _envelope(data: Any, version: int = 1) -> str:
    return json.dumps(
        {"version": version, "minor_version": 1, "key": _KEY, "data": data}
    )


@pytest.mark.asyncio
async def test_first_load_creates_a_private_file_and_a_restart_reads_it(
    map_access: ModuleType, tmp_path: Path
) -> None:
    """The secret survives a restart and is readable by its owner only."""

    hass = _hass(tmp_path)
    await map_access.async_load_map_secret(hass)
    created = map_access._map_secret(hass)

    assert isinstance(created, bytes) and len(created) == 32
    assert json.loads(_file(tmp_path).read_text())["data"] == {"secret": created.hex()}
    assert stat.S_IMODE(_file(tmp_path).stat().st_mode) == 0o600

    restarted = _hass(tmp_path)
    await map_access.async_load_map_secret(restarted)
    assert map_access._map_secret(restarted) == created


@pytest.mark.asyncio
async def test_two_installations_get_different_secrets(
    map_access: ModuleType, tmp_path: Path
) -> None:
    secrets = set()
    for name in ("a", "b"):
        (tmp_path / name).mkdir()
        hass = _hass(tmp_path / name)
        await map_access.async_load_map_secret(hass)
        secrets.add(map_access._map_secret(hass))
    assert len(secrets) == 2


@pytest.mark.asyncio
async def test_concurrent_setups_share_one_secret(
    map_access: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Home Assistant sets the entries of a domain up at the same time."""

    drawn: list[int] = []
    real = map_access.secrets.token_bytes
    monkeypatch.setattr(
        map_access.secrets, "token_bytes", lambda n: drawn.append(n) or real(n)
    )
    on_disk: dict[str, Any] = {}

    async def _load(_self: Any) -> Any:
        # Without the lock every setup reads "nothing yet" in the first loop pass,
        # before any of them stores a secret.
        stored = on_disk.get("data")
        await asyncio.sleep(0)
        return stored

    async def _save(_self: Any, data: Any) -> None:
        on_disk["data"] = data

    monkeypatch.setattr(map_access.Store, "async_load", _load)
    monkeypatch.setattr(map_access.Store, "async_save", _save)
    hass = _hass(tmp_path)

    await asyncio.gather(*(map_access.async_load_map_secret(hass) for _ in range(4)))

    assert drawn == [32]
    assert bytes.fromhex(on_disk["data"]["secret"]) == map_access._map_secret(hass)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text",
    [
        pytest.param(_envelope({"secret": "short"}), id="short-secret"),
        pytest.param(_envelope({"secret": "zz" * 32}), id="not-hex"),
        pytest.param(_envelope({"secret": 7}), id="not-a-string"),
        pytest.param(_envelope({}), id="no-secret"),
        pytest.param(_envelope([_SECRET_HEX]), id="data-is-a-list"),
        pytest.param(_envelope({"secret": _SECRET_HEX}, version=99), id="newer-store"),
        pytest.param(_envelope({"secret": _SECRET_HEX}, version=0), id="older-store"),
        pytest.param('{"unrelated": 1}', id="no-envelope"),
        pytest.param("[1]", id="envelope-is-a-list"),
        pytest.param('"text"', id="envelope-is-a-string"),
    ],
)
async def test_unusable_content_refuses_links_and_is_left_alone(
    map_access: ModuleType,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    text: str,
) -> None:
    """Nothing is written over content the integration does not understand."""

    _write(tmp_path, text)
    hass = _hass(tmp_path)

    await map_access.async_load_map_secret(hass)

    assert map_access._map_secret(hass) is None
    assert _file(tmp_path).read_text(encoding="utf-8") == text
    errors = [
        r.getMessage()
        for r in caplog.records
        if r.name == _MODULE and r.levelno == logging.ERROR
    ]
    assert len(errors) == 1
    assert _SECRET_HEX not in caplog.text


@pytest.mark.asyncio
async def test_broken_json_is_moved_aside_and_replaced(
    map_access: ModuleType, tmp_path: Path
) -> None:
    """Home Assistant keeps the broken file and reports an empty store."""

    broken = _envelope({"secret": _SECRET_HEX})[:-20]
    _write(tmp_path, broken)
    hass = _hass(tmp_path)

    await map_access.async_load_map_secret(hass)

    assert map_access._map_secret(hass) not in (None, bytes.fromhex(_SECRET_HEX))
    kept = list(_file(tmp_path).parent.glob(f"{_KEY}.corrupt.*"))
    assert [path.read_text(encoding="utf-8") for path in kept] == [broken]

    # Home Assistant raised a repair issue as well; flush its delayed save.
    hass.bus.async_fire("homeassistant_final_write")
    await hass.async_block_till_done()


@pytest.mark.asyncio
async def test_a_secret_that_was_not_stored_is_not_used(
    map_access: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The store only logs a failed write; links would die at the next start."""

    async def _lost(_self: Any, _data: Any) -> None:
        return None

    monkeypatch.setattr(map_access.Store, "async_save", _lost)
    hass = _hass(tmp_path)

    await map_access.async_load_map_secret(hass)

    assert map_access._map_secret(hass) is None
    assert "could not be written" in caplog.text


@pytest.mark.asyncio
async def test_a_read_error_is_retried_by_the_next_setup(
    map_access: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A passing fault costs the links until the next setup, not for good."""

    _write(tmp_path, _envelope({"secret": _SECRET_HEX}))
    hass = _hass(tmp_path)

    async def _fail(_self: Any) -> None:
        raise OSError("disk")

    with monkeypatch.context() as patch:
        patch.setattr(map_access.Store, "async_load", _fail)
        await map_access.async_load_map_secret(hass)
    assert map_access._map_secret(hass) is None

    await map_access.async_load_map_secret(hass)
    assert map_access._map_secret(hass) == bytes.fromhex(_SECRET_HEX)


@pytest.mark.asyncio
async def test_removal_deletes_the_file_and_the_loaded_secret(
    map_access: ModuleType, tmp_path: Path
) -> None:
    hass = _hass(tmp_path)
    await map_access.async_load_map_secret(hass)
    before = map_access._map_secret(hass)

    await map_access.async_remove_map_secret(hass)

    assert not _file(tmp_path).exists()
    assert map_access._map_secret(hass) is None

    await map_access.async_load_map_secret(hass)
    assert map_access._map_secret(hass) not in (None, before)


@pytest.mark.asyncio
async def test_a_failed_deletion_does_not_break_the_removal_of_the_entry(
    map_access: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def _fail(_self: Any) -> None:
        raise PermissionError("read-only")

    monkeypatch.setattr(map_access.Store, "async_remove", _fail)
    hass = _hass(tmp_path)
    await map_access.async_load_map_secret(hass)

    await map_access.async_remove_map_secret(hass)

    assert map_access._map_secret(hass) is None
    assert "could not be deleted: PermissionError" in caplog.text


def test_the_state_does_not_print_the_secret(map_access: ModuleType) -> None:
    state = map_access.MapAccessState(secret=bytes.fromhex(_SECRET_HEX))
    assert "ZZZZ" not in repr(state)
    assert "secret" not in repr(state)


@pytest.mark.asyncio
@pytest.mark.parametrize("other_remains", [False, True])
async def test_only_the_last_entry_takes_the_stores_with_it(
    monkeypatch: pytest.MonkeyPatch, other_remains: bool
) -> None:
    """Links of the accounts that stay must keep working."""

    integration = importlib.import_module("custom_components.googlefindmy")
    removed: list[Any] = []

    async def _remove(hass: Any) -> None:
        removed.append(hass)

    async def _no_fcm_release(_hass: Any, _entry: Any = None) -> None:
        return None

    revoked: list[str] = []

    async def _revoke(_hass: Any, *, entry_id: str) -> tuple[int, bool]:
        assert removed == []
        revoked.append(entry_id)
        return 1, True

    monkeypatch.setattr(integration.map_access, "async_remove_map_secret", _remove)
    monkeypatch.setattr(integration.map_links, "async_remove_links_store", _remove)
    monkeypatch.setattr(integration.map_links, "async_revoke_links", _revoke)
    monkeypatch.setattr(integration, "_async_release_shared_fcm", _no_fcm_release)
    monkeypatch.setattr(integration, "_unregister_instance", lambda _entry_id: None)
    entry = make_config_entry(entry_id="entry-remove")
    entries = [entry]
    if other_remains:
        entries.append(make_config_entry(entry_id="entry-other"))
    hass = SimpleNamespace(
        data={"googlefindmy": {"entries": {}, "device_owner_index": {}}},
        config=SimpleNamespace(components=set()),
        config_entries=SimpleNamespace(
            async_entries=lambda _domain=None: list(entries)
        ),
    )

    await integration.async_remove_entry(hass, entry)

    assert removed == ([] if other_remains else [hass, hass])
    assert revoked == ["entry-remove"]
