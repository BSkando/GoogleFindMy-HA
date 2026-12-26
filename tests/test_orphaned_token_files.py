# tests/test_orphaned_token_files.py
"""Token files without a config entry: found, reported, deleted on request."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from homeassistant.helpers import issue_registry as ir

import custom_components.googlefindmy as gfm
from custom_components.googlefindmy import orphaned_token_files as otf
from custom_components.googlefindmy import repairs
from custom_components.googlefindmy.const import DOMAIN
from tests.helpers.config_entries_stub import make_config_entry

A = "01MAKXR8DW1DJD730MXG6ZYMFY"
B = "01MAKXR8DW1DJD730MXG6ZYMFZ"
C = "79d2cbde93ae4fa79b26cedb8f5550d5"
PREFIX = "googlefindmy_secrets_"
_PACKAGE = Path(gfm.__file__).resolve().parent


class _Hass:
    def __init__(self, root: Path) -> None:
        self.data: dict[str, Any] = {}
        self.entries: list[Any] = []
        self.after_job: Any = None
        self.config = SimpleNamespace(path=lambda *p: str(root.joinpath(*p)))
        self.config_entries = SimpleNamespace(async_entries=self._entries)

    def _entries(
        self,
        domain: str | None = None,
        include_ignore: bool = True,
        include_disabled: bool = True,
    ) -> list[Any]:
        return [
            e
            for e in self.entries
            if (domain is None or e.domain == domain)
            and (include_ignore or e.source != "ignore")
            and (include_disabled or not e.disabled_by)
        ]

    async def async_add_executor_job(self, func: Any, *args: Any) -> Any:
        result = func(*args)
        if self.after_job is not None:
            self.after_job(func)
        return result


@pytest.fixture
def hass(tmp_path: Path) -> _Hass:
    (tmp_path / ".storage").mkdir()
    return _Hass(tmp_path)


@pytest.fixture
def issues(monkeypatch: pytest.MonkeyPatch) -> dict[tuple[str, str], dict[str, Any]]:
    store: dict[tuple[str, str], dict[str, Any]] = {}

    def create(_h: Any, domain: str, issue_id: str, **kw: Any) -> None:
        store.setdefault((domain, issue_id), {}).update(kw)

    monkeypatch.setattr(ir, "async_get", lambda _h: SimpleNamespace(issues=store))
    monkeypatch.setattr(ir, "async_create_issue", create)
    monkeypatch.setattr(
        ir, "async_delete_issue", lambda _h, d, i: store.pop((d, i), None)
    )
    monkeypatch.setattr(
        ir, "IssueSeverity", SimpleNamespace(WARNING="warning"), raising=False
    )
    return store


def _put(hass: _Hass, name: str, day: int = 1) -> Path:
    path = Path(hass.config.path(".storage", name))
    path.write_text("aas_et/not-a-real-token", encoding="utf-8")
    stamp = 1_700_000_000 + day * 86400
    os.utime(path, (stamp, stamp))
    return path


async def _submit(hass: _Hass) -> tuple[Any, Any]:
    flow = await repairs.async_create_fix_flow(hass, "orphaned_token_files_x", None)
    assert isinstance(flow, repairs.OrphanedTokenFilesRepairFlow)
    flow.hass = hass
    flow.async_show_form = lambda **kw: {"type": "form", **kw}
    flow.async_abort = lambda **kw: {"type": "abort", **kw}
    flow.async_create_entry = lambda **kw: {"type": "create_entry", **kw}
    return flow, await flow.async_step_init()


@pytest.mark.parametrize(
    "kw",
    [{"disabled_by": "user"}, {"source": "ignore"}, {"domain": "other"}, {}],
    ids=["disabled", "ignored", "other-domain", "plain"],
)
@pytest.mark.asyncio
async def test_file_of_an_existing_entry_is_never_touched(
    hass: _Hass, issues: Any, kw: dict[str, Any]
) -> None:
    hass.entries = [make_config_entry(entry_id=A, **kw)]
    kept, gone = _put(hass, PREFIX + A), _put(hass, PREFIX + B)
    flow, form = await _submit(hass)
    assert form["description_placeholders"]["count"] == "1"
    assert (await flow.async_step_confirm({}))["type"] == "create_entry"
    assert kept.exists()
    assert not gone.exists()


@pytest.mark.asyncio
async def test_entry_added_during_listing_protects_its_file(hass: _Hass) -> None:
    _put(hass, PREFIX + A)
    hass.after_job = lambda _f: hass.entries.append(make_config_entry(entry_id=A))
    assert (await otf.async_scan(hass)).orphans == {}


@pytest.mark.asyncio
async def test_entry_added_between_two_deletions_is_protected(hass: _Hass) -> None:
    first, second = _put(hass, PREFIX + A), _put(hass, PREFIX + B)

    def add(func: Any) -> None:
        if func is otf._unlink_regular:
            hass.entries = [make_config_entry(entry_id=B)]

    hass.after_job = add
    assert await otf.async_delete(hass, [PREFIX + A, PREFIX + B]) == (1, 0)
    assert not first.exists()
    assert second.exists()


@pytest.mark.asyncio
async def test_only_exact_names_of_regular_files_count(
    hass: _Hass, tmp_path: Path
) -> None:
    wanted = {PREFIX + B, PREFIX + C}
    for name in wanted:
        _put(hass, name)
    for name in (
        PREFIX + "default",
        PREFIX + B + ".bak",
        PREFIX + B + "\n",
        PREFIX + B[:-1],
        "x" + PREFIX + B,
        "core.config_entries",
        "googlefindmy_eid_locks",
    ):
        _put(hass, name)
    outside = tmp_path / "outside"
    outside.write_text("keep", encoding="utf-8")
    link = tmp_path / ".storage" / (PREFIX + A)
    link.symlink_to(outside)
    (tmp_path / ".storage" / (PREFIX + A[:-1] + "0")).mkdir()
    assert set((await otf.async_scan(hass)).orphans) == wanted
    assert otf._unlink_regular(str(link)) is False
    assert link.is_symlink()


@pytest.mark.asyncio
async def test_corrupt_copies_are_counted_but_never_deleted(
    hass: _Hass, issues: Any
) -> None:
    copy = _put(hass, f"{PREFIX}{B}.corrupt.2026-12-24T10:00:00.123456+00:00")
    await otf.async_refresh_issue(hass)
    assert issues == {}
    _put(hass, PREFIX + B)
    flow, form = await _submit(hass)
    assert form["description_placeholders"]["corrupt_count"] == "1"
    await flow.async_step_confirm({})
    assert copy.exists()


@pytest.mark.asyncio
async def test_one_issue_with_number_and_dates_only(hass: _Hass, issues: Any) -> None:
    _put(hass, PREFIX + B, day=1)
    _put(hass, PREFIX + C, day=3)
    await otf.async_refresh_issue(hass)
    ((_, issue_id), issue), *rest = issues.items()
    assert not rest
    assert issue["is_fixable"] is True
    placeholders = issue["translation_placeholders"]
    assert placeholders["count"] == "2"
    assert (placeholders["oldest"], placeholders["newest"]) == (
        "2023-11-15",
        "2023-11-17",
    )
    text = issue_id + repr(issue)
    assert B not in text
    assert C not in text
    assert "aas_et" not in text


@pytest.mark.asyncio
async def test_issue_id_follows_the_set_of_files(hass: _Hass, issues: Any) -> None:
    issues[(DOMAIN, "restart_required")] = {}
    issues[("other", "orphaned_token_files_y")] = {}
    first = _put(hass, PREFIX + B)
    await otf.async_refresh_issue(hass)
    before = {i for d, i in issues if i.startswith("orphaned") and d == DOMAIN}
    first.write_text("changed", encoding="utf-8")
    await otf.async_refresh_issue(hass)
    assert {i for d, i in issues if i.startswith("orphaned") and d == DOMAIN} == before
    second = _put(hass, PREFIX + C)
    await otf.async_refresh_issue(hass)
    after = {i for d, i in issues if i.startswith("orphaned") and d == DOMAIN}
    assert len(after) == 1
    assert after != before
    first.unlink()
    second.unlink()
    await otf.async_refresh_issue(hass)
    assert set(issues) == {
        (DOMAIN, "restart_required"),
        ("other", "orphaned_token_files_y"),
    }


@pytest.mark.asyncio
async def test_issue_of_the_same_set_is_not_recreated(
    hass: _Hass, issues: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deleting or persisting the issue would lose that the user ignored it."""
    _put(hass, PREFIX + B)
    await otf.async_refresh_issue(hass)
    deleted: list[str] = []
    monkeypatch.setattr(ir, "async_delete_issue", lambda _h, _d, i: deleted.append(i))
    await otf.async_refresh_issue(hass)
    assert deleted == []
    (issue,) = issues.values()
    assert not issue.get("is_persistent")


@pytest.mark.asyncio
async def test_log_names_only_the_exception_type(
    hass: _Hass,
    issues: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    path = _put(hass, PREFIX + B)

    def fail(_path: str) -> Any:
        raise PermissionError(13, "Permission denied", str(path))

    monkeypatch.setattr(otf.os, "lstat", fail)
    with caplog.at_level(logging.DEBUG, logger=otf.__name__):
        await otf.async_refresh_issue(hass)
    assert "PermissionError" in caplog.text
    assert B not in caplog.text


@pytest.mark.asyncio
async def test_unreadable_storage_keeps_the_issue(
    hass: _Hass, issues: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _put(hass, PREFIX + B)
    await otf.async_refresh_issue(hass)
    before = dict(issues)

    def fail(_path: str) -> list[str]:
        raise PermissionError

    monkeypatch.setattr(otf.os, "listdir", fail)
    await otf.async_refresh_issue(hass)
    assert issues == before
    assert before
    _, result = await _submit(hass)
    assert result["reason"] == "storage_not_readable"


@pytest.mark.asyncio
async def test_partial_failure_is_reported_and_keeps_an_issue(
    hass: _Hass, issues: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _put(hass, PREFIX + B)
    stuck = _put(hass, PREFIX + C)
    real = os.unlink

    def unlink(path: str) -> None:
        if path == str(stuck):
            raise PermissionError
        real(path)

    flow, _ = await _submit(hass)
    monkeypatch.setattr(otf.os, "unlink", unlink)
    result = await flow.async_step_confirm({})
    assert result["type"] == "abort"
    assert result["reason"] == "files_not_deleted"
    assert result["description_placeholders"] == {"deleted": "1", "failed": "1"}
    assert [i["translation_placeholders"]["count"] for i in issues.values()] == ["1"]


@pytest.mark.asyncio
async def test_file_that_was_not_shown_is_not_deleted(hass: _Hass, issues: Any) -> None:
    shown = _put(hass, PREFIX + B)
    flow, _ = await _submit(hass)
    later = _put(hass, PREFIX + C)
    assert (await flow.async_step_confirm({}))["type"] == "create_entry"
    assert not shown.exists()
    assert later.exists()
    assert len(issues) == 1


@pytest.mark.asyncio
async def test_nothing_left_closes_the_issue(hass: _Hass, issues: Any) -> None:
    path = _put(hass, PREFIX + B)
    await otf.async_refresh_issue(hass)
    path.unlink()
    _, result = await _submit(hass)
    assert result["reason"] == "nothing_to_delete"
    assert issues == {}


@pytest.mark.asyncio
async def test_file_vanishing_midway_is_no_failure(
    hass: _Hass, monkeypatch: pytest.MonkeyPatch
) -> None:
    missing = hass.config.path(".storage", PREFIX + B)
    assert otf._unlink_regular(missing) is True
    monkeypatch.setattr(otf.os, "listdir", lambda _p: [PREFIX + B])
    assert (await otf.async_scan(hass)).orphans == {}


@pytest.mark.asyncio
async def test_first_submit_without_a_shown_list_only_shows(
    hass: _Hass, issues: Any
) -> None:
    path = _put(hass, PREFIX + B)
    flow, _ = await _submit(hass)
    flow._shown = None
    assert (await flow.async_step_confirm({}))["type"] == "form"
    assert path.exists()


@pytest.mark.asyncio
async def test_scan_runs_at_once_and_daily_and_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runs: list[str] = []
    armed: list[tuple[Any, Any]] = []
    stopped: list[bool] = []

    async def refresh(_h: Any) -> None:
        runs.append("scan")

    def create_task(_h: Any, coro: Any, *, name: str | None = None) -> None:
        coro.close()
        runs.append(str(name))

    def interval(_h: Any, cb: Any, every: Any) -> Any:
        armed.append((cb, every))
        return lambda: stopped.append(True)

    deleted: list[str] = []
    monkeypatch.setattr(gfm, "async_refresh_issue", refresh)
    monkeypatch.setattr(gfm, "_async_create_task", create_task)
    monkeypatch.setattr(gfm, "async_track_time_interval", interval)
    monkeypatch.setattr(
        gfm.ir, "async_delete_issue", lambda _h, _d, i: deleted.append(i)
    )
    bucket: Any = {}
    gfm._register_orphan_scan(SimpleNamespace(), bucket)
    assert runs == ["googlefindmy.orphaned_token_files"]
    ((callback, every),) = armed
    assert every.days == 1
    callback(None)
    assert len(runs) == 2
    gfm._teardown_orphan_scan(SimpleNamespace(), bucket)
    assert stopped == [True]
    assert "orphan_scan_unsub" not in bucket
    assert deleted == []


@pytest.mark.asyncio
async def test_scan_waits_for_a_running_deletion(hass: _Hass, issues: Any) -> None:
    """Without the lock, a scan publishes files that are just being deleted."""
    _put(hass, PREFIX + B)
    listed, resume = asyncio.Event(), asyncio.Event()
    run = hass.async_add_executor_job

    async def paused(func: Any, *args: Any) -> Any:
        result = await run(func, *args)
        if func is otf._list_files and not listed.is_set():
            listed.set()
            await resume.wait()
        return result

    hass.async_add_executor_job = paused  # type: ignore[method-assign]
    scan = asyncio.create_task(otf.async_refresh_issue(hass))
    await listed.wait()
    deletion = asyncio.create_task(otf.async_delete(hass, [PREFIX + B]))
    after = asyncio.create_task(otf.async_refresh_issue(hass))
    for _ in range(20):
        await asyncio.sleep(0)
    assert not deletion.done()
    resume.set()
    assert await deletion == (1, 0)
    await asyncio.gather(scan, after)
    assert issues == {}


@pytest.mark.asyncio
async def test_file_of_an_entry_being_removed_is_held(hass: _Hass, issues: Any) -> None:
    """The entry is no longer listed, but its own clean-up still runs."""
    _put(hass, PREFIX + B)
    await otf.async_refresh_issue(hass)
    before = set(issues)
    going = _put(hass, PREFIX + A)
    otf.async_hold_removed_entry(hass, A)
    await otf.async_refresh_issue(hass)
    assert set(issues) == before
    assert await otf.async_delete(hass, [PREFIX + A]) == (0, 0)
    assert going.exists()
    await otf.async_refresh_issue(hass, removed_entry_id=A)
    assert set(issues) != before
    (issue,) = issues.values()
    assert issue["translation_placeholders"]["count"] == "2"


@pytest.mark.asyncio
async def test_hold_ends_only_after_a_running_scan(
    hass: _Hass, issues: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scan that listed the file before the purge must still see the hold."""
    going = _put(hass, PREFIX + A)
    otf.async_hold_removed_entry(hass, A)
    published: list[dict[str, float]] = []
    monkeypatch.setattr(
        otf, "_publish", lambda _h, scan: published.append(scan.orphans)
    )
    listed, resume = asyncio.Event(), asyncio.Event()
    run = hass.async_add_executor_job

    async def paused(func: Any, *args: Any) -> Any:
        result = await run(func, *args)
        listed.set()
        await resume.wait()
        return result

    hass.async_add_executor_job = paused  # type: ignore[method-assign]
    daily = asyncio.create_task(otf.async_refresh_issue(hass))
    await listed.wait()
    going.unlink()
    last = asyncio.create_task(otf.async_refresh_issue(hass, removed_entry_id=A))
    for _ in range(20):
        await asyncio.sleep(0)
    resume.set()
    await asyncio.gather(daily, last)
    assert published == [{}, {}]


@pytest.mark.asyncio
async def test_end_of_one_removal_keeps_the_hold_of_another(hass: _Hass) -> None:
    _put(hass, PREFIX + A)
    _put(hass, PREFIX + B)
    otf.async_hold_removed_entry(hass, A)
    otf.async_hold_removed_entry(hass, B)
    await otf.async_refresh_issue(hass, removed_entry_id=A)
    assert set((await otf.async_scan(hass)).orphans) == {PREFIX + A}


def _placeholders(text: str) -> set[str]:
    return set(re.findall(r"{(\w+)}", text))


@pytest.mark.parametrize(
    "path",
    [_PACKAGE / "strings.json", *sorted((_PACKAGE / "translations").glob("*.json"))],
    ids=lambda path: path.stem,
)
def test_every_language_uses_the_placeholders_of_the_code(path: Path) -> None:
    """A placeholder missing in a text hides a number from its readers."""
    issue = json.loads(path.read_text(encoding="utf-8"))["issues"][
        "orphaned_token_files"
    ]
    flow = issue["fix_flow"]
    confirm = flow["step"]["confirm"]
    assert f"**{confirm['submit']}**" in confirm["description"]
    supplied = set(otf.OrphanScan({PREFIX + B: 0.0}, 0).placeholders)
    assert _placeholders(confirm["description"]) == supplied
    assert _placeholders(flow["abort"]["files_not_deleted"]) == {"deleted", "failed"}
    for text in (
        issue["title"],
        confirm["title"],
        confirm["submit"],
        flow["abort"]["nothing_to_delete"],
        flow["abort"]["storage_not_readable"],
    ):
        assert _placeholders(text) == set()
