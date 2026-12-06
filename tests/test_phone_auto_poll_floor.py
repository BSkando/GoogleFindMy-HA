# tests/test_phone_auto_poll_floor.py
"""Schedule of automatic requests to phones without a canonical ID.

A phone row (``locate_route == "phone"``) without an own interval runs on the
class default ``PHONE_DEFAULT_POLL_INTERVAL_S`` (900 s), not on the account
interval: each automatic request shows a notification on the phone. Like every
row it is due one interval after its anchor, the moment of its last attempt.
Trackers in the same account keep the account interval. The switch "automatic
location requests" is off without a choice and skips the phone when it is off.

The clock is steered, never slept (C-12): ``polling.time`` and the clock of the
POST stamps (``helpers/locate_clock.py``) are both replaced by a shifted
``time`` module, so the schedule and the stamps read the same clock.
"""

from __future__ import annotations

import time
from typing import Any, cast
from unittest.mock import patch

import pytest

from custom_components.googlefindmy import api as api_module
from custom_components.googlefindmy import const
from custom_components.googlefindmy.api import GoogleFindMyAPI
from custom_components.googlefindmy.coordinator import locate as locate_module
from custom_components.googlefindmy.coordinator.helpers import locate_clock
from tests.test_coordinator_automatic_polling import (
    _DispatchingAPI,
    _make_coordinator,
    _ShiftedTime,
    polling_module,
)
from tests.test_phone_locate_flow import (
    _ANDROID_ID,
    _ENTRY_A,
    _PHONE_A1,
    _answering_nova,
    _Cache,
    _drain_background,
    _install_nova,
    _raw_action_numbers,
    _receiver,
)

pytestmark = pytest.mark.asyncio

_PHONE = {"id": _PHONE_A1, "name": "Phone A1", "locate_route": "phone"}
_TRACKER = {"id": "tracker-1", "name": "Tag 1"}
_OPT_DISABLED = "automatic_polling_disabled"
_OPT_ENABLED = "automatic_polling_enabled"


def _floor() -> int:
    value = getattr(const, "PHONE_DEFAULT_POLL_INTERVAL_S", None)
    if value is None:
        pytest.fail("const.PHONE_DEFAULT_POLL_INTERVAL_S is missing")
    return cast(int, value)


def _coordinator(
    monkeypatch: pytest.MonkeyPatch,
    *,
    interval: int,
    options: dict[str, Any] | None = None,
    devices: list[dict[str, Any]] | None = None,
    api: Any = None,
) -> tuple[Any, Any]:
    api = api if api is not None else _DispatchingAPI()
    devices = devices or [_PHONE, _TRACKER]
    # Every device here is turned on unless the test stores its own choice.
    options = {_OPT_ENABLED: [d["id"] for d in devices], **(options or {})}
    coord = _make_coordinator(monkeypatch, options=options, api=api)
    coord.location_poll_interval = interval
    coord.min_poll_interval = const.DEFAULT_MIN_POLL_INTERVAL
    coord._last_device_list = [dict(d) for d in devices]
    return coord, api


async def _cycle(coord: Any, shift: float) -> None:
    """One cycle ``shift`` seconds after the first; always due for the account."""
    shifted = _ShiftedTime(shift)
    with (
        patch.object(polling_module, "time", shifted),
        patch.object(locate_module, "time", shifted),
        patch.object(locate_clock, "time", shifted),
    ):
        coord._last_poll_mono = (
            time.monotonic() + shift - float(coord.location_poll_interval) - 1.0
        )
        # The device list stays fresh on the shifted clock (not under test here).
        coord._last_list_poll_mono = time.monotonic() + shift
        for dev in coord._last_device_list:
            coord._device_location_data[dev["id"]] = {"last_seen": time.time()}
        await coord._async_update_data()
        # The refresh only arms the wake-up time; the cycle starts there.
        coord._poll_call_later.fire_due()
        await _drain_background(coord)


def _calls_of(api: Any, dev_id: str) -> int:
    return sum(1 for call in api.calls if call == dev_id)


async def test_class_default_is_the_single_source_and_others_are_unchanged() -> None:
    """The phone floor is gone; the class default carries the 900 s alone."""
    assert _floor() == 900
    assert "PHONE_DEFAULT_POLL_INTERVAL_S" in const.__all__
    assert not hasattr(const, "PHONE_MIN_AUTO_POLL_INTERVAL_S")
    assert "PHONE_MIN_AUTO_POLL_INTERVAL_S" not in const.__all__
    # Regression check: the general lower bound stays as it is. The account
    # default was raised to 7200 s on purpose (per-device intervals).
    assert const.DEFAULT_MIN_POLL_INTERVAL == 60
    assert const.DEFAULT_LOCATION_POLL_INTERVAL == 7200
    assert const.PHONE_DEFAULT_POLL_INTERVAL_S == 900


async def test_phone_turned_on_is_polled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coord, api = _coordinator(monkeypatch, interval=300)
    await _cycle(coord, 0.0)
    assert _calls_of(api, _PHONE_A1) == 1
    assert _calls_of(api, _TRACKER["id"]) == 1


async def test_phone_without_a_choice_is_not_polled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A phone is off by default like every tracker; the tracker turned on is polled."""
    coord, api = _coordinator(
        monkeypatch, interval=300, options={_OPT_ENABLED: [_TRACKER["id"]]}
    )
    await _cycle(coord, 0.0)
    assert _calls_of(api, _PHONE_A1) == 0
    assert _calls_of(api, _TRACKER["id"]) == 1


async def test_phone_switched_off_is_not_polled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coord, api = _coordinator(
        monkeypatch, interval=300, options={_OPT_DISABLED: [_PHONE_A1]}
    )
    await _cycle(coord, 0.0)
    await _cycle(coord, 5000.0)
    assert _calls_of(api, _PHONE_A1) == 0
    assert _calls_of(api, _TRACKER["id"]) == 2


@pytest.mark.parametrize("interval", [60, 300])
async def test_short_account_interval_phone_waits_for_its_default(
    monkeypatch: pytest.MonkeyPatch, interval: int
) -> None:
    """Account 60 s or 300 s: the tracker after 300 s, the phone after 900 s.

    The tracker runs on its interval, but never inside the request floor of
    300 s (``tracker_request_floor_s()``), so 60 s acts as 300 s. Each row
    runs on its own anchor: the tracker asked at ``floor - 1`` is not due
    again at ``floor``, the phone asked at 0 is.
    """
    floor = _floor()
    coord, api = _coordinator(monkeypatch, interval=interval)
    tracker_every = max(interval, coord.tracker_request_floor_s())

    await _cycle(coord, 0.0)
    assert (_calls_of(api, _PHONE_A1), _calls_of(api, _TRACKER["id"])) == (1, 1)

    await _cycle(coord, float(tracker_every))
    assert (_calls_of(api, _PHONE_A1), _calls_of(api, _TRACKER["id"])) == (1, 2)

    await _cycle(coord, float(floor - 1))
    assert (_calls_of(api, _PHONE_A1), _calls_of(api, _TRACKER["id"])) == (1, 3)

    await _cycle(coord, float(floor))
    assert (_calls_of(api, _PHONE_A1), _calls_of(api, _TRACKER["id"])) == (2, 3)


async def test_long_account_interval_does_not_reach_the_phone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Account 1800 s: the phone keeps its class default of 900 s."""
    coord, api = _coordinator(monkeypatch, interval=1800)

    await _cycle(coord, 0.0)
    await _cycle(coord, float(_floor() - 1))
    assert (_calls_of(api, _PHONE_A1), _calls_of(api, _TRACKER["id"])) == (1, 1)
    await _cycle(coord, float(_floor()))
    assert (_calls_of(api, _PHONE_A1), _calls_of(api, _TRACKER["id"])) == (2, 1)
    await _cycle(coord, 1800.0)
    assert (_calls_of(api, _PHONE_A1), _calls_of(api, _TRACKER["id"])) == (3, 2)


async def test_without_a_stamp_the_phone_is_due_after_a_restart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stamp lives in memory; after a restart the phone is due once."""
    coord, api = _coordinator(monkeypatch, interval=60, devices=[_PHONE])
    coord._locate_requested_mono = {}
    await _cycle(coord, 0.0)
    assert _calls_of(api, _PHONE_A1) == 1


async def test_tracker_with_a_fresh_stamp_waits_for_the_request_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tracker row with a fresh POST stamp waits for the request floor.

    Before the floor per tracker only the phone route was gated and the
    tracker was asked again after its account interval of 60 s.
    """
    coord, api = _coordinator(monkeypatch, interval=60, devices=[_TRACKER])
    coord._locate_requested_mono = {_TRACKER["id"]: time.monotonic()}
    await _cycle(coord, 60.0)
    assert _calls_of(api, _TRACKER["id"]) == 0
    await _cycle(coord, float(coord.tracker_request_floor_s()))
    assert _calls_of(api, _TRACKER["id"]) == 1


async def test_av_cycle_sends_a_phone_row_only_over_the_phone_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Action whitelist: the cycle reaches the phone only with action 4 on the wire."""
    rx = _receiver({_ENTRY_A: "push-token-of-a"})
    nova = _answering_nova(rx)
    _install_nova(monkeypatch, nova)
    monkeypatch.setattr(api_module, "_FCM_ReceiverGetter", lambda _entry: rx)
    real_api = GoogleFindMyAPI(cache=_Cache(_ENTRY_A))
    real_api._phone_targets[_PHONE_A1] = _ANDROID_ID

    tracker_posts: list[str] = []

    async def _no_tracker_path(*args: Any, **_kwargs: Any) -> Any:
        tracker_posts.append(str(args[:1]))
        raise AssertionError("the tracker path must not run for a phone row")

    monkeypatch.setattr(
        api_module, "get_location_data_for_device", _no_tracker_path, raising=False
    )
    coord, _ = _coordinator(monkeypatch, interval=300, devices=[_PHONE], api=real_api)
    coord.api = real_api

    await _cycle(coord, 0.0)

    assert [_raw_action_numbers(p) for p, _ in nova.calls] == [{4}]
    assert tracker_posts == []
