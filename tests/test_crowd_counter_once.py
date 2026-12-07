# tests/test_crowd_counter_once.py
"""``crowd_sourced_updates`` counts each accepted crowd report exactly once.

Every CROWDSOURCED and AGGREGATED report leaves the decoder with a
``_report_hint`` (``decrypt_locations._infer_report_hint``), and the commit in
``update_device_cache`` counts that hint once the fusion accepted the report.
Two paths counted a second time on top: the manual locate also counted the
``crowdsourced`` label, and the push fan-out also counted
``is_own_report is False``. These tests drive the real entry points (poll
cycle, manual locate, push flush) against a real coordinator, so each path is
pinned at one count per report, and an own report at zero.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from custom_components.googlefindmy.Auth import fcm_receiver_ha
from custom_components.googlefindmy.Auth.fcm_receiver_ha import FcmReceiverHA
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.decrypted_location import (
    WrappedLocation,
)
from custom_components.googlefindmy.ProtoDecoders import Common_pb2
from tests.helpers.config_entries_stub import make_config_entry

# The poll test examines an automatic location request, so the tracker is on.
pytestmark = pytest.mark.usefixtures("automatic_polling_on")

_ENTRY = "entry-id"
_DEVICE = "dev-1"
_STAT = "crowd_sourced_updates"


class _DummyCache:
    async def async_get_cached_value(self, _key: str) -> None:  # pragma: no cover
        return None

    async def async_set_cached_value(
        self, _key: str, _value: object
    ) -> None:  # pragma: no cover
        return None


class _DummyBus:
    def async_listen(
        self, *_args: object, **_kwargs: object
    ) -> Any:  # pragma: no cover
        return lambda: None

    def async_fire(self, *_args: object, **_kwargs: object) -> None:  # pragma: no cover
        return None


class _DummyHass:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.bus = _DummyBus()
        self.data: dict[str, Any] = {}

    def async_create_task(self, coro: Any, *, name: str | None = None) -> Any:
        return self.loop.create_task(coro, name=name)


class _Api:
    def __init__(self, report: dict[str, Any]) -> None:
        self.report = report

    async def async_get_device_location(
        self, _dev_id: str, _dev_name: str
    ) -> dict[str, Any]:
        return dict(self.report)


def _coordinator(
    monkeypatch: pytest.MonkeyPatch, report: dict[str, Any]
) -> tuple[GoogleFindMyCoordinator, dict[str, int]]:
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    coordinator = GoogleFindMyCoordinator(
        _DummyHass(asyncio.get_running_loop()), cache=_DummyCache()
    )
    coordinator.config_entry = make_config_entry(
        entry_id=_ENTRY, options={}, data={}, title="Test Entry"
    )
    coordinator.api = _Api(report)
    coordinator._get_google_home_filter = lambda: None
    coordinator._is_fcm_ready_soft = lambda: True
    coordinator._get_ignored_set = set
    coordinator._last_device_list = [{"id": _DEVICE, "name": "Tag"}]
    coordinator.data = []
    coordinator.last_update_success = True
    coordinator.last_exception = None
    coordinator.async_set_update_error = lambda _exc: None
    coordinator.async_set_updated_data = lambda _data: None
    counts: dict[str, int] = {}

    def _increment(stat_name: str) -> None:
        counts[stat_name] = counts.get(stat_name, 0) + 1

    coordinator.increment_stat = _increment  # type: ignore[method-assign]
    return coordinator, counts


async def _settle(coordinator: GoogleFindMyCoordinator) -> None:
    save_task = coordinator._stats_save_task
    if save_task is not None:
        save_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await save_task


# The commit stores ``last_seen`` as whole seconds, so the checks that the
# report was really committed compare within one second.


def _prior_fix(now: float) -> dict[str, Any]:
    return {
        "latitude": 49.866,
        "longitude": 10.839,
        "accuracy": 50.0,
        "last_seen": now - 600.0,
        "status": "coordinate",
    }


def _own_flag(status: int, server_flag: bool) -> bool:
    """The flag as ``WrappedLocation`` hands it on (empty publicKeyRandom)."""

    return WrappedLocation(
        decrypted_location=b"",
        time=0.0,
        accuracy=50.0,
        status=status,
        is_own_report=server_flag,
        is_network_report=False,
        name="",
    ).is_own_report


# Status, server isOwnReport flag, hint, expected count. The hint is what
# ``_infer_report_hint`` gives the status; the AGGREGATED row carries the live
# server flag True, which the decrypt layer now drops.
_CASES = [
    pytest.param("CROWDSOURCED", False, "in_all_areas", 1, id="crowdsourced"),
    pytest.param("AGGREGATED", True, "high_traffic", 1, id="aggregated-own-flag"),
    pytest.param("LAST_KNOWN", True, None, 0, id="own-gps"),
]


def _report(
    now: float, status: str, server_flag: bool, hint: str | None
) -> dict[str, Any]:
    """A report five minutes after the prior fix, about 33 m north of it."""

    code = int(Common_pb2.Status.Value(status))
    report: dict[str, Any] = {
        "latitude": 49.8663,
        "longitude": 10.839,
        "accuracy": 50.0,
        "last_seen": now - 300.0,
        "status": status,
        "status_code": code,
        "is_own_report": _own_flag(code, server_flag),
        "is_network_report": False,
    }
    if hint is not None:
        report["_report_hint"] = hint
    return report


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "server_flag", "hint", "expected"), _CASES)
async def test_manual_locate_counts_once(
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    server_flag: bool,
    hint: str | None,
    expected: int,
) -> None:
    """T-ZAEHL-ORTUNG: red before the fix for CROWDSOURCED (counted 2)."""

    now = time.time()
    coordinator, counts = _coordinator(
        monkeypatch, _report(now, status, server_flag, hint)
    )
    coordinator.update_device_cache(_DEVICE, _prior_fix(now))
    counts.clear()

    await coordinator.async_locate_device(_DEVICE)
    await _settle(coordinator)

    assert coordinator._device_location_data[_DEVICE]["last_seen"] == pytest.approx(
        now - 300.0, abs=1.0
    )
    assert counts.get(_STAT, 0) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "server_flag", "hint", "expected"), _CASES)
async def test_poll_counts_once(
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    server_flag: bool,
    hint: str | None,
    expected: int,
) -> None:
    """T-ZAEHL-ABFRAGE: already right before the fix; pinned so it stays."""

    now = time.time()
    coordinator, counts = _coordinator(
        monkeypatch, _report(now, status, server_flag, hint)
    )
    coordinator.update_device_cache(_DEVICE, _prior_fix(now))
    counts.clear()

    await coordinator._async_start_poll_cycle(
        [{"id": _DEVICE, "name": "Tag"}], force=True
    )
    await _settle(coordinator)

    assert coordinator._device_location_data[_DEVICE]["last_seen"] == pytest.approx(
        now - 300.0, abs=1.0
    )
    assert counts.get(_STAT, 0) == expected


# ---------------------------------------------------------------- push (T-ZAEHL-PUSH)


def _receiver(monkeypatch: pytest.MonkeyPatch, coordinator: Any) -> FcmReceiverHA:
    """A receiver that fans out to ``coordinator`` through the real write path."""

    receiver = FcmReceiverHA()
    receiver._entry_caches[_ENTRY] = MagicMock()
    monkeypatch.setattr(
        fcm_receiver_ha.decoder_module,
        "parse_device_update_protobuf",
        MagicMock(return_value=object()),
    )
    monkeypatch.setattr(receiver, "_is_sound_acknowledgement", lambda *_a: False)
    monkeypatch.setattr(receiver, "_note_decrypt_success_for_entry", lambda _e: None)
    # The debounce timer is out of scope: each test flushes by hand.
    monkeypatch.setattr(receiver, "_schedule_flush", lambda _key: None)
    monkeypatch.setattr(receiver, "_coordinators_for_entries", lambda _e: [coordinator])
    return receiver


async def _push_and_flush(
    monkeypatch: pytest.MonkeyPatch, receiver: FcmReceiverHA, record: dict[str, Any]
) -> None:
    monkeypatch.setattr(
        fcm_receiver_ha,
        "async_decrypt_location_response_locations",
        AsyncMock(return_value=[dict(record)]),
    )
    await receiver._process_background_update(_ENTRY, _DEVICE, "00", {_ENTRY})
    await receiver._flush((_ENTRY, _DEVICE))


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "server_flag", "hint", "expected"), _CASES)
async def test_push_counts_once(
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    server_flag: bool,
    hint: str | None,
    expected: int,
) -> None:
    """T-ZAEHL-PUSH: red before the fix for both crowd statuses (counted 2).

    The foreign report carries ``is_own_report=False`` explicitly, the form
    the old flag count matched.
    """

    now = time.time()
    coordinator, counts = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _prior_fix(now))
    counts.clear()
    receiver = _receiver(monkeypatch, coordinator)

    await _push_and_flush(
        monkeypatch, receiver, _report(now, status, server_flag, hint)
    )
    await _settle(coordinator)

    assert coordinator._device_location_data[_DEVICE]["last_seen"] == pytest.approx(
        now - 300.0, abs=1.0
    )
    assert counts.get(_STAT, 0) == expected


@pytest.mark.asyncio
async def test_push_semantic_row_is_not_a_crowd_update(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SEMANTIC push carries ``is_own_report=False`` but no hint.

    The old flag count booked it as a crowd update on the push path only; the
    poll and the manual locate never did. All three paths now agree.
    """

    now = time.time()
    coordinator, counts = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _prior_fix(now))
    counts.clear()
    receiver = _receiver(monkeypatch, coordinator)

    await _push_and_flush(
        monkeypatch,
        receiver,
        {
            "latitude": None,
            "longitude": None,
            "semantic_name": "Living room",
            "last_seen": now - 300.0,
            "status": "SEMANTIC",
            "status_code": int(Common_pb2.Status.SEMANTIC),
            "is_own_report": False,
            "is_network_report": True,
        },
    )
    await _settle(coordinator)

    assert counts.get(_STAT, 0) == 0


class _FallbackCoordinator:
    """A partial coordinator without ``update_device_cache``."""

    def __init__(self) -> None:
        self._device_location_data: dict[str, dict[str, Any]] = {}
        self.counts: dict[str, int] = {}
        self.config_entry = None

    def increment_stat(self, stat_name: str) -> None:
        self.counts[stat_name] = self.counts.get(stat_name, 0) + 1

    def push_updated(
        self, _device_ids: list[str], *, reset_baseline: bool = True
    ) -> None:
        return None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("server_flag", "expected"),
    [
        pytest.param(False, 1, id="foreign"),
        pytest.param(True, 0, id="own"),
    ],
)
async def test_push_fallback_write_still_counts_the_flag(
    monkeypatch: pytest.MonkeyPatch, server_flag: bool, expected: int
) -> None:
    """Without ``update_device_cache`` nobody reads the hint, so the flag counts."""

    now = time.time()
    coordinator = _FallbackCoordinator()
    receiver = _receiver(monkeypatch, coordinator)
    status = "CROWDSOURCED" if not server_flag else "LAST_KNOWN"
    hint = "in_all_areas" if not server_flag else None

    await _push_and_flush(
        monkeypatch, receiver, _report(now, status, server_flag, hint)
    )

    assert coordinator._device_location_data[_DEVICE]["last_seen"] == pytest.approx(
        now - 300.0, abs=1.0
    )
    assert coordinator.counts.get(_STAT, 0) == expected
