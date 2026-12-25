# tests/test_map_links_store.py
"""The store of the public map links, against Home Assistant's own store class.

Most tests write real files below ``tmp_path``. The rules: a link exists only if it
is on disk, a revoked one opens nothing from the first moment, and a file that
cannot be used is neither trusted nor overwritten.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import stat
import sys
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

_PKG = "custom_components.googlefindmy"
_KEY = "googlefindmy_map_links"
_NOW = 1_800_000_000
_DAY = 86_400
_LINK = {
    "link_id": "a" * 32,
    "entry_id": "entry-1",
    "device_id": "device-a",
    "name": "Holiday",
    "created_at": _NOW - _DAY,
    "expires_at": None,
}


@pytest.fixture
def links(
    use_real_homeassistant_modules: None, monkeypatch: pytest.MonkeyPatch
) -> Iterator[ModuleType]:
    """Import the module afresh, bound to the real ``Store``."""

    package = importlib.import_module(_PKG)
    name = f"{_PKG}.map_links"
    monkeypatch.setattr(package, "map_links", None, raising=False)
    monkeypatch.delitem(sys.modules, name, raising=False)
    module = importlib.import_module(name)
    monkeypatch.setitem(sys.modules, name, sys.modules.pop(name))
    # Positive control: not the stub of conftest.py.
    assert module.Store.__module__ == "homeassistant.helpers.storage"
    monkeypatch.setattr(module.time, "time", lambda: float(_NOW))
    yield module


def _hass(tmp_path: Path, *entry_ids: str) -> Any:
    from homeassistant.core import HomeAssistant  # noqa: PLC0415

    hass = HomeAssistant(str(tmp_path))
    entries = [SimpleNamespace(entry_id=x) for x in entry_ids or ("entry-1", "entry-2")]
    hass.config_entries = SimpleNamespace(async_entries=lambda _domain: entries)
    return hass


async def _started(links: ModuleType, tmp_path: Path, secret_id: str = "id") -> Any:
    hass = _hass(tmp_path)
    await links.async_load_links(hass, secret_id)
    return hass


def _file(tmp_path: Path) -> Path:
    return tmp_path / ".storage" / _KEY


def _write(tmp_path: Path, text: str) -> None:
    _file(tmp_path).parent.mkdir(exist_ok=True)
    _file(tmp_path).write_text(text, encoding="utf-8")


def _envelope(*records: Any, version: int = 1, **data: Any) -> str:
    return json.dumps(
        {
            "version": version,
            "minor_version": 1,
            "key": _KEY,
            "data": {"secret_id": "id", "links": list(records), **data},
        }
    )


def _on_disk(tmp_path: Path) -> list[str]:
    return [x["name"] for x in json.loads(_file(tmp_path).read_text())["data"]["links"]]


def _names(found: list[Any]) -> list[str]:
    return [link.name for link in found]


# --------------------------------- Creating ---------------------------------


@pytest.mark.asyncio
async def test_a_link_survives_a_restart(links: ModuleType, tmp_path: Path) -> None:
    hass = await _started(links, tmp_path)
    week = await links.async_create_link(hass, "entry-1", "device-a", "Holiday", 7)
    always = await links.async_create_link(hass, "entry-2", "device-b", "Club", None)

    assert len(week.link_id) == 32 and week.link_id != always.link_id
    assert (week.created_at, week.expires_at) == (_NOW, _NOW + 7 * _DAY)
    assert always.expires_at is None
    assert stat.S_IMODE(_file(tmp_path).stat().st_mode) == 0o600
    assert links.active_links(hass) == [week, always]
    assert links.active_links(await _started(links, tmp_path)) == [week, always]


@pytest.mark.asyncio
async def test_a_link_ends_exactly_at_its_expiry(
    links: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hass = await _started(links, tmp_path)
    await links.async_create_link(hass, "entry-1", "device-a", "Short", 1)
    monkeypatch.setattr(links.time, "time", lambda: _NOW + _DAY - 0.5)
    assert _names(links.active_links(hass)) == ["Short"]
    monkeypatch.setattr(links.time, "time", lambda: float(_NOW + _DAY))
    assert links.active_links(hass) == []
    # The next write and the next start drop its record.
    assert links.active_links(await _started(links, tmp_path)) == []
    await links.async_create_link(hass, "entry-1", "device-a", "Next", 1)
    assert _on_disk(tmp_path) == ["Next"]


@pytest.mark.asyncio
async def test_a_link_that_cannot_be_saved_is_not_created(
    links: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hass = await _started(links, tmp_path)

    async def _lost(_self: Any, _data: Any) -> None:
        """Home Assistant logs a failed write and returns."""

    monkeypatch.setattr(links.Store, "async_save", _lost)
    assert await links.async_create_link(hass, "entry-1", "d", "Lost", 7) is None
    assert links.active_links(hass) == links.unsaved_links(hass) == []


@pytest.mark.asyncio
async def test_links_created_at_the_same_time_are_all_kept(
    links: ModuleType, tmp_path: Path
) -> None:
    hass = await _started(links, tmp_path)
    await asyncio.gather(
        *(links.async_create_link(hass, "entry-1", "d", str(n), 7) for n in range(4))
    )
    assert sorted(_on_disk(tmp_path)) == ["0", "1", "2", "3"]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("  Oma,\n Urlaub\t", "Oma, Urlaub"),
        ("a\u202eb\u2066c", "abc"),
        ("a\ud800\x00b", "a b"),
        ("<b>x</b>", "<b>x</b>"),
        ("\U0001f468\u200d\U0001f467", "\U0001f468\u200d\U0001f467"),
        ("x" * 64, "x" * 64),
        ("x" * 65, None),
        ("", None),
        (" \n ", None),
        ("\u200b\u200d", None),
    ],
)
def test_a_name_is_one_readable_line(
    links: ModuleType, name: str, expected: str | None
) -> None:
    assert links.clean_name(name) == expected


# --------------------------------- Revoking ---------------------------------


@pytest.mark.asyncio
async def test_revoking_one_link_leaves_the_others(
    links: ModuleType, tmp_path: Path
) -> None:
    hass = await _started(links, tmp_path)
    first = await links.async_create_link(hass, "entry-1", "device-a", "First", 7)
    await links.async_create_link(hass, "entry-1", "device-a", "Second", 7)
    await links.async_create_link(hass, "entry-2", "device-b", "Third", 7)

    assert await links.async_revoke_links(hass, link_id=first.link_id) == (1, True)
    assert _on_disk(tmp_path) == ["Second", "Third"]
    assert await links.async_revoke_links(hass, link_id=first.link_id) == (0, True)
    assert await links.async_revoke_links(hass, entry_id="entry-1") == (1, True)
    assert _on_disk(tmp_path) == _names(links.active_links(hass)) == ["Third"]
    await links.async_create_link(hass, "entry-1", "device-a", "Fourth", 7)
    assert await links.async_revoke_links(hass) == (2, True)
    assert _on_disk(tmp_path) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["lost", "raises", "unreadable"])
async def test_a_revoked_link_is_refused_at_once_and_reported_until_it_is_saved(
    links: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    """After a failed write the file still holds the link and would bring it back."""

    hass = await _started(links, tmp_path)
    link = await links.async_create_link(hass, "entry-1", "device-a", "Leaked", None)
    await links.async_create_link(hass, "entry-1", "device-a", "Good", None)

    async def _fail(_self: Any, *_args: Any) -> None:
        if fault != "lost":
            raise OSError("disk")

    with monkeypatch.context() as broken:
        method = "async_load" if fault == "unreadable" else "async_save"
        broken.setattr(links.Store, method, _fail)
        assert await links.async_revoke_links(hass, link_id=link.link_id) == (1, False)
        assert _names(links.active_links(hass)) == ["Good"]
        assert links.unsaved_links(hass) == [link]
        # Trying again concerns the same link and still fails.
        assert await links.async_revoke_links(hass, link_id=link.link_id) == (1, False)

    assert await links.async_revoke_links(hass, link_id=link.link_id) == (1, True)
    assert links.unsaved_links(hass) == []
    assert _names(links.active_links(await _started(links, tmp_path))) == ["Good"]


@pytest.mark.asyncio
async def test_any_later_write_settles_a_revocation(
    links: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hass = await _started(links, tmp_path)
    await links.async_create_link(hass, "entry-1", "device-a", "Leaked", None)

    async def _lost(_self: Any, _data: Any) -> None:
        return None

    with monkeypatch.context() as broken:
        broken.setattr(links.Store, "async_save", _lost)
        assert await links.async_revoke_links(hass) == (1, False)
    await links.async_create_link(hass, "entry-1", "device-a", "Next", 7)
    assert links.unsaved_links(hass) == []
    assert _on_disk(tmp_path) == ["Next"]


@pytest.mark.asyncio
async def test_a_link_revoked_during_a_write_is_not_taken_for_deleted(
    links: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hass = await _started(links, tmp_path)
    old = await links.async_create_link(hass, "entry-1", "device-a", "Old", None)
    save = links.Store.async_save
    pending: list[asyncio.Task[Any]] = []

    async def _save(self: Any, data: Any) -> None:
        if not pending:
            pending.append(
                asyncio.ensure_future(
                    links.async_revoke_links(hass, link_id=old.link_id)
                )
            )
            await asyncio.sleep(0)
            assert _names(links.active_links(hass)) == []
        await save(self, data)

    monkeypatch.setattr(links.Store, "async_save", _save)
    await links.async_create_link(hass, "entry-1", "device-a", "New", None)
    assert links.unsaved_links(hass) == [old]
    assert await pending[0] == (1, True)
    assert links.unsaved_links(hass) == []
    assert _on_disk(tmp_path) == ["New"]


@pytest.mark.asyncio
@pytest.mark.parametrize("which", [{"entry_id": "entry-1"}, {}])
async def test_revoking_includes_a_link_that_is_just_being_created(
    links: ModuleType, tmp_path: Path, which: dict[str, str]
) -> None:
    hass = await _started(links, tmp_path)
    creating = asyncio.ensure_future(
        links.async_create_link(hass, "entry-1", "device-a", "New", None)
    )
    await asyncio.sleep(0)
    assert await links.async_revoke_links(hass, **which) == (1, True)
    assert (await creating).name == "New"
    assert links.active_links(hass) == links.unsaved_links(hass) == []
    assert _on_disk(tmp_path) == []


@pytest.mark.asyncio
async def test_two_revocations_at_the_same_time_both_report_their_link(
    links: ModuleType, tmp_path: Path
) -> None:
    """The first write settles both; the second must not say "not found"."""

    hass = await _started(links, tmp_path)
    one = await links.async_create_link(hass, "entry-1", "device-a", "One", None)
    two = await links.async_create_link(hass, "entry-1", "device-a", "Two", None)
    # While this one holds the lock, both links are refused already.
    creating = links.async_create_link(hass, "entry-1", "device-a", "New", None)
    _new, *revoked = await asyncio.gather(
        creating,
        links.async_revoke_links(hass, link_id=one.link_id),
        links.async_revoke_links(hass, link_id=two.link_id),
    )
    assert revoked == [(1, True), (1, True)]
    assert _on_disk(tmp_path) == ["New"]


@pytest.mark.asyncio
async def test_the_last_change_wins_while_home_assistant_stops(
    links: ModuleType, tmp_path: Path
) -> None:
    """A store then writes at the very end, and only one may do so."""

    from homeassistant.core import CoreState  # noqa: PLC0415

    hass = await _started(links, tmp_path)
    old = await links.async_create_link(hass, "entry-1", "device-a", "Old", None)
    hass.set_state(CoreState.stopping)
    await links.async_create_link(hass, "entry-1", "device-a", "New", None)
    assert await links.async_revoke_links(hass, link_id=old.link_id) == (1, True)

    final_writes = hass.bus.async_listeners()["homeassistant_final_write"]
    assert final_writes == 1
    hass.set_state(CoreState.final_write)
    hass.bus.async_fire("homeassistant_final_write")
    await hass.async_block_till_done()
    assert _on_disk(tmp_path) == ["New"]


# ---------------------------------- Loading ---------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "text",
    [
        pytest.param(_envelope(_LINK, version=99), id="newer-store"),
        pytest.param(_envelope(_LINK, version=0), id="older-store"),
        pytest.param('{"unrelated": 1}', id="no-envelope"),
        pytest.param("[1]", id="envelope-is-a-list"),
        pytest.param(_envelope(secret_id=1), id="no-fingerprint"),
        pytest.param(_envelope(links={}), id="links-are-no-list"),
        pytest.param(json.dumps({"version": 1, "key": _KEY, "data": [1]}), id="list"),
        *(
            pytest.param(_envelope(_LINK, {**_LINK, **change}), id=str(change))
            for change in (
                {"link_id": "short"},
                {"link_id": "A" * 32},
                {"link_id": 7},
                {"entry_id": ""},
                {"device_id": None},
                {"name": ["x"]},
                {"created_at": "now"},
                {"expires_at": 1.5},
                {"expires_at": True},
                {"extra": 1},
            )
        ),
        pytest.param(_envelope("text"), id="record-is-text"),
        pytest.param(_envelope({"link_id": "a" * 32}), id="record-is-short"),
    ],
)
async def test_a_file_with_other_content_is_refused_and_kept(
    links: ModuleType,
    tmp_path: Path,
    text: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _write(tmp_path, text)
    hass = await _started(links, tmp_path)

    assert links.links_available(hass) is False
    assert links.active_links(hass) == []
    assert await links.async_create_link(hass, "entry-1", "device-a", "New", 7) is None
    # Nothing works, but nothing could be deleted either.
    assert await links.async_revoke_links(hass) == (0, False)
    assert _file(tmp_path).read_text(encoding="utf-8") == text
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "a" * 32 not in caplog.text and "Holiday" not in caplog.text

    # A later setup reads the repaired file.
    _write(tmp_path, _envelope(_LINK))
    await links.async_load_links(hass, "id")
    assert _names(links.active_links(hass)) == ["Holiday"]


@pytest.mark.asyncio
async def test_broken_json_means_no_links(links: ModuleType, tmp_path: Path) -> None:
    """Home Assistant moves such a file aside and reports an empty store."""

    _write(tmp_path, _envelope(_LINK)[:-20])
    hass = await _started(links, tmp_path)
    assert links.links_available(hass) is True
    assert links.active_links(hass) == []
    # Home Assistant raised a repair issue as well; flush its delayed save.
    hass.bus.async_fire("homeassistant_final_write")
    await hass.async_block_till_done()


@pytest.mark.asyncio
async def test_records_that_cannot_work_any_more_are_not_loaded(
    links: ModuleType, tmp_path: Path
) -> None:
    records = [
        _LINK,
        {**_LINK, "link_id": "b" * 32, "entry_id": "removed"},
        {**_LINK, "link_id": "c" * 32, "expires_at": _NOW},
    ]
    _write(tmp_path, _envelope(*records))
    hass = await _started(links, tmp_path)
    assert [link.link_id for link in links.active_links(hass)] == ["a" * 32]


@pytest.mark.asyncio
async def test_links_of_another_secret_are_dropped(
    links: ModuleType, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Their addresses are dead; listing them would say otherwise."""

    _write(tmp_path, _envelope(_LINK))
    hass = await _started(links, tmp_path, "another")
    assert links.links_available(hass) is True
    assert links.active_links(hass) == []
    assert "belong to another map access store" in caplog.text


@pytest.mark.asyncio
async def test_concurrent_setups_load_once(
    links: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second load would replace what was created or revoked in between."""

    loads: list[None] = []

    async def _load(_self: Any) -> None:
        loads.append(None)
        await asyncio.sleep(0)

    monkeypatch.setattr(links.Store, "async_load", _load)
    hass = _hass(tmp_path)
    await asyncio.gather(*(links.async_load_links(hass, "id") for _ in range(3)))
    assert len(loads) == 1


@pytest.mark.asyncio
async def test_before_the_store_is_loaded_there_are_no_links(
    links: ModuleType, tmp_path: Path
) -> None:
    hass = _hass(tmp_path)
    assert links.links_available(hass) is False
    assert links.active_links(hass) == links.unsaved_links(hass) == []
    assert await links.async_create_link(hass, "entry-1", "d", "x", 7) is None
    assert await links.async_revoke_links(hass) == (0, False)


@pytest.mark.asyncio
async def test_the_store_is_removed_with_the_last_entry(
    links: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    hass = await _started(links, tmp_path)
    await links.async_create_link(hass, "entry-1", "device-a", "Holiday", 7)
    await links.async_remove_links_store(hass)
    assert not _file(tmp_path).exists()
    assert links.links_available(hass) is False
    await links.async_remove_links_store(hass)
    # Without a state, because the setup never got that far.
    _write(tmp_path, _envelope(_LINK))
    await links.async_remove_links_store(_hass(tmp_path))
    assert not _file(tmp_path).exists()

    async def _fail(_self: Any) -> None:
        raise PermissionError("no")

    monkeypatch.setattr(links.Store, "async_remove", _fail)
    await links.async_remove_links_store(hass)
    assert "could not be deleted: PermissionError" in caplog.text


@pytest.mark.asyncio
async def test_a_change_that_waits_does_not_bring_the_removed_store_back(
    links: ModuleType, tmp_path: Path
) -> None:
    hass = await _started(links, tmp_path)
    old = await links.async_create_link(hass, "entry-1", "device-a", "Old", None)
    # The first one holds the lock; the others get it in this order.
    _created, _removed, revoked, refused = await asyncio.gather(
        links.async_create_link(hass, "entry-1", "device-a", "New", 7),
        links.async_remove_links_store(hass),
        links.async_revoke_links(hass, link_id=old.link_id),
        links.async_create_link(hass, "entry-1", "device-a", "Late", 7),
    )
    assert revoked == (1, True)
    assert refused is None
    assert not _file(tmp_path).exists()
    assert links.active_links(hass) == links.unsaved_links(hass) == []

    await links.async_load_links(hass, "id")
    assert await links.async_create_link(hass, "entry-1", "device-a", "Again", 7)
    assert _on_disk(tmp_path) == ["Again"]
