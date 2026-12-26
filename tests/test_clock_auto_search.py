# tests/test_clock_auto_search.py
"""Short search after a new pairing, full search on request (``clock_auto_search.py``)."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, Final

import pytest
from homeassistant.config_entries import ConfigEntryState

from custom_components.googlefindmy import clock_auto_search, repairs
from custom_components.googlefindmy.clock_auto_search import (
    AUTO_SEARCH_AHEAD_DAYS,
    AUTO_SEARCH_FULL_MIN_BUDGET_S,
    AUTO_SEARCH_FULL_WAIT_S,
    AUTO_SEARCH_GRACE_S,
    AUTO_SEARCH_NEAR_MIN_RSSI,
    AUTO_SEARCH_PAIR_DATE_MAX_AGE_S,
    AUTO_SEARCH_PRESENCE_MAX_AGE_S,
    AUTO_SEARCH_SHORT_BUDGET_S,
    AUTO_SEARCH_WAIT_LIMIT_S,
    RETRY_NOT_LOADED,
    RETRY_REQUESTED,
    STATE_NOT_FOUND,
    STATE_PENDING,
    TRIGGER_PAIR_DATE,
    BeaconClockAutoSearch,
    DeviceRecord,
    pair_date_raises_event,
    records_from_stored,
)
from custom_components.googlefindmy.const import (
    DATA_CLOCK_AUTO_SEARCH,
    DOMAIN,
    OPT_AUTOMATIC_CLOCK_SEARCH,
    OPT_LOCAL_EID_RESOLUTION_ENABLED,
    PHONE_ID_PREFIX,
)
from custom_components.googlefindmy.coordinator.main import DeviceIdentity
from custom_components.googlefindmy.eid_clock_recovery import (
    RESULT_MATCH,
    RESULT_NO_MATCH,
    RESULT_NO_TARGETS,
    RESULT_TIME_BUDGET_EXHAUSTED,
    SEARCH_AHEAD_MAX_DAYS,
    HeardEidBuffer,
)
from custom_components.googlefindmy.location_row_markers import POSITION_SEEN_KEY
from tests.helpers.config_entries_stub import make_config_entry

DAY = 86400
NOW = 1_796_688_000
PAIR_DATE = NOW - 2 * DAY
DEVICE = "reg-one"
OTHER = "reg-two"
ENTRY = "entry-1"
OTHER_ENTRY = "entry-2"
# Arbitrary test bytes, no real key material.
EIK = bytes(range(32))
# The key of OTHER: another tracker, unless a test shares a key on purpose.
OTHER_EIK = bytes(range(1, 33))

# Arbitrary coordinates of the home zone of the tests.
HOME = (10.0, 20.0)

MODULE_LOGGER = "custom_components.googlefindmy.clock_auto_search"

# What ``_Harness.finish`` reports for a search that was cancelled.
CANCELLED: Final = "cancelled"

# The translation keys of the repair issue, and the abort reasons its fix
# flow can end with under each of them: the key may change while a dialog
# is open, and the frontend reads the texts under the key it opened with.
NEAR_KEY: Final = "beacon_clock_near_scanner"
FOUND_KEY: Final = "beacon_clock_not_found"
SEARCHING_KEY: Final = "beacon_clock_searching"
ABORT_REASONS: Final = {
    "search_requested",
    "search_stopped",
    "search_not_running",
    "integration_not_loaded",
    "automatic_search_off",
    "local_resolution_off",
}


def _identity(registry_id: str = DEVICE, **overrides: Any) -> DeviceIdentity:
    fields: dict[str, Any] = {
        "registry_id": registry_id,
        "canonical_id": f"account:{registry_id}",
        "identity_key": EIK if registry_id == DEVICE else OTHER_EIK,
        "config_entry_id": ENTRY,
        "pair_date": PAIR_DATE,
    }
    fields.update(overrides)
    return DeviceIdentity(**fields)


class _Store:
    """Stand-in for ``homeassistant.helpers.storage.Store``."""

    payload: Any = None
    saves = 0

    def __init__(self, *_args: Any, **_kwargs: Any) -> None:
        pass

    async def async_load(self) -> Any:
        return type(self).payload

    async def async_save(self, payload: Any) -> None:
        type(self).payload = payload
        type(self).saves += 1


class _Resolver:
    """Resolver double: the test sets what was heard and how a search ends."""

    def __init__(self) -> None:
        self.identities: list[DeviceIdentity] = [_identity()]
        self.targets = 1
        # Targets heard at AUTO_SEARCH_NEAR_MIN_RSSI or stronger; ``None``:
        # as many as ``targets``.
        self.near_targets: int | None = None
        self.target_filters: list[int | None] = []
        # The time filter of each count; ``None`` for the short search.
        self.target_since: list[float | None] = []
        # A real buffer, if a test hears advertisements through it; the
        # counts above stand in otherwise.
        self.buffer: HeardEidBuffer | None = None
        self.now = float(NOW)
        self.running = False
        self.sightings: dict[str, Any] = {}
        self.report: dict[str, Any] = {"result": RESULT_NO_MATCH}
        self.calls: list[tuple[list[DeviceIdentity], dict[str, Any]]] = []
        self.gate: asyncio.Event | None = None

    def clock_search_identities(self) -> dict[str, list[DeviceIdentity]]:
        grouped: dict[str, list[DeviceIdentity]] = {}
        for identity in self.identities:
            grouped.setdefault(identity.registry_id, []).append(identity)
        return grouped

    def clock_search_target_count(
        self, min_rssi: int | None = None, heard_since: float | None = None
    ) -> int:
        self.target_filters.append(min_rssi)
        self.target_since.append(heard_since)
        if self.buffer is not None:
            return sum(
                1
                for heard in self.buffer.targets(self.now).values()
                if (min_rssi is None or (heard.rssi or -999) >= min_rssi)
                and (heard_since is None or heard.observed_at >= heard_since)
            )
        if min_rssi is None or self.near_targets is None:
            return self.targets
        return self.near_targets

    @property
    def clock_search_running(self) -> bool:
        return self.running

    def last_confirmed_sighting(self, registry_id: str) -> Any:
        return self.sightings.get(registry_id)

    async def async_recover_beacon_clock(
        self, identities: Sequence[DeviceIdentity], **options: Any
    ) -> dict[str, Any]:
        self.calls.append((list(identities), options))
        if self.gate is not None:
            await self.gate.wait()
        return dict(self.report)


def _home_row(seen: int, **overrides: Any) -> dict[str, Any]:
    """Return a cloud row: an own report of ``seen`` inside the home zone."""
    return {
        "latitude": HOME[0] + 0.0002,
        "longitude": HOME[1],
        "last_seen": seen,
        "is_own_report": True,
        "is_network_report": False,
        **overrides,
    }


class _Harness:
    """The automatic search on doubles, with a clock the test moves."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _Store.payload = None
        _Store.saves = 0
        self.unsubscribed = 0
        self.intervals: list[Any] = []
        # The callbacks the timer would call, one per armed interval.
        self.timer_actions: list[Any] = []
        # Cloud rows per Google device id, and the zones Home Assistant knows.
        # A device without a row of its own is at home by a report of a
        # minute ago, so that a test about something else does not have to
        # place it; ``everybody_home = False`` leaves such a device without
        # any cloud position.
        self.rows: dict[str, Any] = {}
        self.everybody_home = True
        # Google ids the coordinator double puts on the phone route.
        self.phone_route: set[str] = set()
        self.clock = NOW
        self.zones: dict[str, Any] = {
            "zone.home": SimpleNamespace(
                attributes={
                    "latitude": HOME[0],
                    "longitude": HOME[1],
                    "radius": 100.0,
                }
            )
        }
        self.tasks: list[asyncio.Task[Any]] = []

        def _track(_hass: Any, action: Any, interval: Any) -> Any:
            self.intervals.append(interval)
            self.timer_actions.append(action)

            def _unsub() -> None:
                self.unsubscribed += 1

            return _unsub

        monkeypatch.setattr(clock_auto_search, "Store", _Store)
        # The issue registry and the device registry, as far as they are used.
        self.issues: dict[str, dict[str, Any]] = {}
        self.devices: dict[str, Any] = {
            DEVICE: SimpleNamespace(name="Tracker one", name_by_user="Keys"),
            OTHER: SimpleNamespace(name="Tracker two", name_by_user=None),
        }

        def _create_issue(
            _hass: Any, domain: str, issue_id: str, **fields: Any
        ) -> None:
            assert domain == DOMAIN
            self.issues[issue_id] = fields

        def _delete_issue(_hass: Any, domain: str, issue_id: str) -> None:
            assert domain == DOMAIN
            self.issues.pop(issue_id, None)

        def _get_issue(domain: str, issue_id: str) -> Any:
            fields = self.issues.get(issue_id) if domain == DOMAIN else None
            if fields is None:
                return None
            return SimpleNamespace(
                translation_placeholders=fields.get("translation_placeholders")
            )

        monkeypatch.setattr(clock_auto_search.ir, "async_create_issue", _create_issue)
        monkeypatch.setattr(clock_auto_search.ir, "async_delete_issue", _delete_issue)
        monkeypatch.setattr(
            clock_auto_search.ir,
            "async_get",
            lambda _hass: SimpleNamespace(
                async_get_issue=_get_issue,
                issues={(DOMAIN, issue_id): None for issue_id in self.issues},
            ),
        )
        monkeypatch.setattr(
            clock_auto_search.dr,
            "async_get",
            lambda _hass: SimpleNamespace(async_get=self.devices.get),
        )
        monkeypatch.setattr(clock_auto_search, "async_track_time_interval", _track)

        def _create(coro: Any, name: str | None = None) -> asyncio.Task[Any]:
            task = asyncio.get_running_loop().create_task(coro, name=name)
            self.tasks.append(task)
            return task

        entry = make_config_entry(entry_id=ENTRY)
        entry.state = ConfigEntryState.LOADED
        # The entry's own options: switched on here, since the default is
        # off; a test switches the search off through them.
        self.options: dict[str, Any] = entry.options
        self.options[OPT_AUTOMATIC_CLOCK_SEARCH] = True
        # Config entries by id; ``second_entry`` adds one.
        self.entries: dict[str, Any] = {ENTRY: entry}
        self.hass: Any = SimpleNamespace(
            config_entries=SimpleNamespace(
                async_get_entry=self.entries.get,
                async_entries=lambda domain=None: list(self.entries.values()),
            ),
            async_create_background_task=_create,
            data={DOMAIN: {"entries": {ENTRY: SimpleNamespace(coordinator=self)}}},
            states=SimpleNamespace(get=self.zones.get),
        )
        self.resolver = _Resolver()
        self.search = BeaconClockAutoSearch(self.hass, self.resolver)
        self.hass.data[DOMAIN][DATA_CLOCK_AUTO_SEARCH] = self.search

    def second_entry(self) -> Any:
        """Add a second loaded config entry with the search switched on."""
        entry = make_config_entry(entry_id=OTHER_ENTRY)
        entry.state = ConfigEntryState.LOADED
        entry.options[OPT_AUTOMATIC_CLOCK_SEARCH] = True
        self.entries[OTHER_ENTRY] = entry
        self.hass.data[DOMAIN]["entries"][OTHER_ENTRY] = SimpleNamespace(
            coordinator=self
        )
        return entry

    def is_on_phone_route(self, device_id: str) -> bool:
        """Coordinator double: whether the device list makes it a phone."""
        return device_id in self.phone_route

    def get_device_location_data(self, device_id: str) -> Any:
        """Coordinator double: the cached cloud row of a device."""
        row = self.rows.get(device_id)
        if row is None and self.everybody_home:
            return _home_row(self.clock - 60)
        return row

    def at_home(self, seen: int, registry_id: str = DEVICE, **overrides: Any) -> None:
        """Let the cloud place a device at home by an own report of ``seen``."""
        self.rows[registry_id] = _home_row(seen, **overrides)

    def away(self, now: int, registry_id: str = DEVICE) -> None:
        """Let the cloud place a device outside the home zone, freshly."""
        self.rows[registry_id] = _home_row(now - 60, latitude=HOME[0] + 0.01)

    async def tick(self, now: int) -> None:
        self.clock = now
        self.resolver.now = float(now)
        await self.search.async_tick(now=now)

    async def finish(self) -> list[Any]:
        """Wait for the searches that were started and return their outcomes.

        A search that was cancelled counts as ``CANCELLED``. One that is still
        held after a few seconds fails the test instead of hanging it.
        """
        outcomes: list[Any] = []
        for task in self.tasks:
            try:
                outcomes.append(await asyncio.wait_for(task, timeout=5))
            except asyncio.CancelledError:
                outcomes.append(CANCELLED)
        self.tasks.clear()
        return outcomes

    async def searching(self, now: int) -> asyncio.Task[Any]:
        """Tick at ``now`` with the resolver held, and return the running search."""
        self.resolver.gate = asyncio.Event()
        await self.tick(now)
        await asyncio.sleep(0)
        task = self.search.search_task
        assert task is not None
        return task

    async def not_found(self) -> int:
        """Raise an event and let its search find nothing; return the time."""
        self.resolver.report = {"result": RESULT_NO_MATCH}
        await self.raised()
        await self.tick(NOW + AUTO_SEARCH_GRACE_S)
        assert await self.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
        return NOW + AUTO_SEARCH_GRACE_S

    async def after_wait(self, requested_at: int | None = None) -> None:
        """Tick once the wait after a request is over (``AUTO_SEARCH_FULL_WAIT_S``).

        ``requested_at`` is the time of the request; the wall clock for one
        made through the fix flow, which reads it.
        """
        at = int(time.time()) if requested_at is None else requested_at
        await self.tick(at + AUTO_SEARCH_FULL_WAIT_S)

    def flow(self, device_id: str | None = DEVICE) -> Any:
        """Return the fix flow of the repair issue, bound to this ``hass``."""
        flow = repairs.BeaconClockSearchRepairFlow(device_id)
        flow.hass = self.hass  # normally injected by the repairs flow manager
        return flow

    async def raised(self, now: int = NOW) -> None:
        """Start and let the device's pairing date raise an event at ``now``."""
        await self.search.async_start()
        await self.tick(now)
        assert self.search.event_for(DEVICE) is not None


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch) -> _Harness:
    return _Harness(monkeypatch)


# --- The pairing date as an event ---------------------------------------------


@pytest.mark.parametrize(
    ("known", "pair_date", "raises"),
    [
        (None, PAIR_DATE, True),
        (None, NOW - AUTO_SEARCH_PAIR_DATE_MAX_AGE_S, True),
        (None, NOW - AUTO_SEARCH_PAIR_DATE_MAX_AGE_S - 1, False),
        (None, None, False),
        (None, NOW + 1, False),
        (DeviceRecord(pair_date=PAIR_DATE), PAIR_DATE, False),
        (DeviceRecord(pair_date=PAIR_DATE), PAIR_DATE - 1, False),
        (DeviceRecord(pair_date=PAIR_DATE - 400 * DAY), PAIR_DATE, True),
        (DeviceRecord(pair_date=None), PAIR_DATE, True),
        (DeviceRecord(pair_date=NOW - 400 * DAY), NOW - 300 * DAY, False),
    ],
)
def test_only_a_later_and_recent_pairing_date_raises_an_event(
    known: DeviceRecord | None, pair_date: int | None, raises: bool
) -> None:
    assert pair_date_raises_event(known, pair_date, now=NOW) is raises


@pytest.mark.asyncio
async def test_a_new_pairing_date_raises_one_event_and_is_remembered(
    harness: _Harness,
) -> None:
    await harness.raised()

    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.trigger, event.state, event.created, event.pair_date) == (
        TRIGGER_PAIR_DATE,
        STATE_PENDING,
        NOW,
        PAIR_DATE,
    )
    assert _Store.payload == {
        "devices": {
            DEVICE: {
                "pair_date": PAIR_DATE,
                "event": {
                    "trigger": TRIGGER_PAIR_DATE,
                    "created": NOW,
                    "state": STATE_PENDING,
                    "pair_date": PAIR_DATE,
                    "retry": False,
                    "full": False,
                    "short_done": False,
                    "rate": None,
                    "targets": None,
                },
            }
        }
    }
    # The same date again is no second event and no second write.
    saves = _Store.saves
    await harness.tick(NOW + 60)
    assert _Store.saves == saves
    assert harness.resolver.calls == []


@pytest.mark.asyncio
async def test_an_old_pairing_date_is_remembered_without_an_event(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [_identity(pair_date=NOW - 400 * DAY)]
    await harness.search.async_start()
    await harness.tick(NOW)

    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["pair_date"] == NOW - 400 * DAY

    # The tracker is provisioned anew: now there is one.
    harness.resolver.identities = [_identity(pair_date=NOW + DAY)]
    await harness.tick(NOW + DAY + 60)
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date == NOW + DAY


@pytest.mark.asyncio
async def test_a_missing_pairing_date_is_no_change(harness: _Harness) -> None:
    await harness.raised()
    harness.resolver.identities = [_identity(pair_date=None)]
    await harness.tick(NOW + 60)
    assert _Store.payload["devices"][DEVICE]["pair_date"] == PAIR_DATE
    assert harness.search.event_for(DEVICE) is not None


@pytest.mark.asyncio
async def test_a_pairing_date_that_goes_back_and_forth_raises_nothing_again(
    harness: _Harness,
) -> None:
    # P, then an earlier fallback date A while the pairing date is missing,
    # then P again: the event of P and its issue stand, nothing searches again.
    failed_at = await harness.not_found()
    event = harness.search.event_for(DEVICE)
    saves = _Store.saves
    for step, pair_date in enumerate((PAIR_DATE - 5 * DAY, PAIR_DATE), start=1):
        harness.resolver.identities = [_identity(pair_date=pair_date)]
        await harness.tick(failed_at + 60 * step)
        assert harness.search.event_for(DEVICE) is event
        assert set(harness.issues) == {ISSUE_ID}
    await harness.finish()
    assert len(harness.resolver.calls) == 1
    assert _Store.saves == saves
    assert _Store.payload["devices"][DEVICE]["pair_date"] == PAIR_DATE


@pytest.mark.asyncio
@pytest.mark.parametrize("phone", ["device type", "phone row id", "phone route"])
async def test_a_phone_raises_no_event(harness: _Harness, phone: str) -> None:
    # A phone is at home by its own reports and never heard as an FMDN frame.
    if phone == "device type":
        harness.resolver.identities = [_identity(device_type=20)]
    elif phone == "phone row id":
        harness.resolver.identities = [
            _identity(canonical_id=f"account:{PHONE_ID_PREFIX}0123")
        ]
    else:
        harness.phone_route.add(DEVICE)
    await harness.search.async_start()
    for now in (NOW, NOW + AUTO_SEARCH_GRACE_S, NOW + DAY):
        await harness.tick(now)
    await harness.finish()
    assert harness.search.event_for(DEVICE) is None
    assert harness.resolver.calls == []
    assert harness.issues == {}
    # The date is remembered all the same.
    assert _Store.payload["devices"][DEVICE]["pair_date"] == PAIR_DATE


@pytest.mark.asyncio
async def test_the_stored_event_of_a_phone_is_dropped_with_its_issue(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    # Classified as a phone after the event was raised (or by a later version).
    harness.phone_route.add(DEVICE)
    await harness.tick(failed_at + 60)
    assert harness.search.event_for(DEVICE) is None
    assert harness.issues == {}


@pytest.mark.parametrize("device_type", [None, 0, 1, 2, 26])
def test_trackers_and_headphones_may_advertise(
    harness: _Harness, device_type: int | None
) -> None:
    identity = _identity(device_type=device_type)
    assert harness.search._advertises_fmdn(identity) is True


# --- Waiting -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_no_search_before_the_regular_lookup_had_its_time(
    harness: _Harness,
) -> None:
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S - 1)
    assert harness.resolver.calls == []

    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await harness.finish()
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_a_match_of_the_regular_lookup_settles_the_event_without_a_search(
    harness: _Harness,
) -> None:
    await harness.raised()
    # Seen under the new provisioning: the clock is where it is expected.
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=PAIR_DATE)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)

    assert harness.search.event_for(DEVICE) is None
    assert harness.resolver.calls == []
    assert _Store.payload["devices"][DEVICE]["event"] is None


@pytest.mark.asyncio
async def test_a_sighting_from_before_the_provisioning_settles_nothing(
    harness: _Harness,
) -> None:
    await harness.raised()
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=PAIR_DATE - 1)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await harness.finish()
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_without_targets_the_event_waits_and_then_expires_silently(
    harness: _Harness, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=MODULE_LOGGER)
    harness.resolver.targets = 0
    await harness.raised()

    # It waits for as long as its pairing date is recent, not for 48 hours.
    last = PAIR_DATE + AUTO_SEARCH_PAIR_DATE_MAX_AGE_S
    for now in (NOW + AUTO_SEARCH_GRACE_S, NOW + AUTO_SEARCH_WAIT_LIMIT_S + 1, last):
        await harness.tick(now)
        assert harness.search.event_for(DEVICE) is not None
    assert harness.resolver.calls == []

    await harness.tick(last + 1)
    assert harness.search.event_for(DEVICE) is None
    assert harness.resolver.calls == []
    # Dropped without a record above DEBUG and without a repair issue.
    assert caplog.records == []
    assert harness.issues == {}
    # And it does not come back for the same pairing date.
    await harness.tick(last + 120)
    assert harness.search.event_for(DEVICE) is None


_ABSENT_ROWS: Final = [
    pytest.param(None, id="no cloud position"),
    pytest.param({"latitude": HOME[0] + 0.01}, id="outside the home zone"),
    pytest.param({"age": AUTO_SEARCH_PRESENCE_MAX_AGE_S + 1}, id="old report"),
    pytest.param({"age": -60}, id="report from the future"),
    pytest.param({"is_own_report": False}, id="not an own report"),
    pytest.param({"is_network_report": True}, id="report of the network"),
    pytest.param({"latitude": None}, id="no coordinates"),
    pytest.param({"last_seen": None}, id="no time"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("row", _ABSENT_ROWS)
async def test_a_tracker_not_known_at_home_is_searched_briefly_without_a_request(
    harness: _Harness, row: dict[str, Any] | None, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=MODULE_LOGGER)
    harness.everybody_home = False
    await harness.raised()

    # Foreign advertisements are in range the whole time, the grace period is
    # over, and the tracker of the event is not known to be at home: for
    # minutes, for days, and until its pairing date is no longer recent. One
    # short search runs (a match would be proof by the key), and its failure
    # raises no request.
    last = PAIR_DATE + AUTO_SEARCH_PAIR_DATE_MAX_AGE_S
    for now in (NOW + AUTO_SEARCH_GRACE_S, NOW + 5 * DAY, last):
        if row is not None:
            overrides = dict(row)
            harness.at_home(now - overrides.pop("age", 600), **overrides)
        await harness.tick(now)
        await harness.finish()
        event = harness.search.event_for(DEVICE)
        assert event is not None and event.short_done
        assert event.state == STATE_PENDING
    assert len(harness.resolver.calls) == 1
    assert harness.issues == {}

    await harness.tick(last + 1)
    assert harness.search.event_for(DEVICE) is None
    assert len(harness.resolver.calls) == 1
    assert harness.issues == {}
    assert [record.levelno for record in caplog.records] == [logging.INFO] * 2
    assert "waiting for the tracker to be reported at home" in caplog.text


@pytest.mark.asyncio
async def test_a_tracker_away_whose_clock_is_found_needs_no_presence(
    harness: _Harness,
) -> None:
    harness.everybody_home = False
    harness.resolver.report = {"result": RESULT_MATCH}
    await harness.raised()
    harness.away(NOW + AUTO_SEARCH_GRACE_S)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_FOUND]
    assert harness.search.event_for(DEVICE) is None
    assert harness.issues == {}


@pytest.mark.asyncio
async def test_the_request_waits_for_the_tracker_to_come_home(
    harness: _Harness,
) -> None:
    harness.everybody_home = False
    harness.resolver.report = {
        "result": RESULT_NO_MATCH,
        "counters_checked": 600,
        "duration_s": 30.0,
    }
    await harness.raised()
    harness.away(NOW + AUTO_SEARCH_GRACE_S)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert harness.issues == {}

    # Still away: nothing, and no second short search.
    harness.away(NOW + DAY)
    await harness.tick(NOW + DAY)
    assert await harness.finish() == []
    assert harness.issues == {}

    # Reported at home: the request, from the rate measured before.
    back = NOW + 2 * DAY
    harness.at_home(back - 600)
    await harness.tick(back)
    assert await harness.finish() == []
    assert len(harness.resolver.calls) == 1
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_NOT_FOUND
    issue = harness.issues[ISSUE_ID]
    assert issue["translation_key"] == "beacon_clock_near_scanner"
    windows = clock_auto_search.AUTO_SEARCH_COUNTER_WINDOWS
    assert issue["translation_placeholders"]["hours"] == str(-(-windows // (20 * 3600)))
    # It survives a restart as the waiting state did.
    assert _Store.payload is not None
    stored = _Store.payload["devices"][DEVICE]["event"]
    assert (stored["short_done"], stored["rate"]) == (True, 20.0)


@pytest.mark.asyncio
async def test_a_waiting_request_is_kept_across_a_restart(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness.everybody_home = False
    harness.resolver.report = {
        "result": RESULT_NO_MATCH,
        "counters_checked": 600,
        "duration_s": 30.0,
    }
    await harness.raised()
    harness.away(NOW + AUTO_SEARCH_GRACE_S)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await harness.finish()

    restarted = BeaconClockAutoSearch(harness.hass, harness.resolver)
    await restarted.async_start()
    event = restarted.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.short_done, event.rate) == (STATE_PENDING, True, 20.0)
    harness.at_home(NOW + DAY - 60)
    await restarted.async_tick(now=NOW + DAY)
    assert len(harness.resolver.calls) == 1
    assert ISSUE_ID in harness.issues
    restarted.stop()


@pytest.mark.asyncio
async def test_the_requested_search_reports_even_if_the_tracker_seems_away(
    harness: _Harness,
) -> None:
    # The user placed the tracker next to a scanner; an old cloud position
    # elsewhere does not hold back the finding.
    await harness.not_found()
    harness.everybody_home = False
    harness.away(NOW + DAY)
    await harness.flow().async_step_confirm({})
    await harness.after_wait()
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.full
    assert harness.issues[ISSUE_ID]["translation_key"] == "beacon_clock_not_found"


@pytest.mark.asyncio
async def test_a_full_search_without_a_rate_keeps_the_measured_one(
    harness: _Harness,
) -> None:
    harness.resolver.report = {
        "result": RESULT_NO_MATCH,
        "counters_checked": 600,
        "duration_s": 30.0,
    }
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    harness.resolver.report = {"result": RESULT_NO_MATCH}
    await harness.flow().async_step_confirm({})
    await harness.finish()
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.rate == 20.0


@pytest.mark.parametrize("rate", [0, -5.0, float("inf"), float("nan"), True, "20"])
def test_a_stored_rate_that_is_no_rate_is_forgotten(rate: Any) -> None:
    records = records_from_stored(
        {
            "devices": {
                DEVICE: {
                    "pair_date": PAIR_DATE,
                    "event": {
                        "trigger": TRIGGER_PAIR_DATE,
                        "created": NOW,
                        "state": STATE_PENDING,
                        "rate": rate,
                    },
                }
            }
        }
    )
    event = records[DEVICE].event
    assert event is not None and event.rate is None


@pytest.mark.parametrize(
    ("offset", "accuracy", "home"),
    [
        (0.0015, None, False),  # about 167 m from the centre of a 100 m zone
        (0.0, -500.0, True),
        (0.00091, None, False),  # about 100.7 m
        (0.00091, 1.0, True),
        (0.0015, 50.0, False),
        (0.0015, 100.0, True),  # as Home Assistant's zone test counts it
        (0.0015, True, False),
        (0.00091, True, False),
        (0.0015, -500.0, False),
        (0.0015, float("inf"), False),
        (0.0015, "far", False),
    ],
)
def test_presence_counts_the_accuracy_of_the_report(
    harness: _Harness, offset: float, accuracy: Any, home: bool
) -> None:
    harness.at_home(NOW - 60, latitude=HOME[0] + offset, accuracy=accuracy)
    assert harness.search._present_at_home(_identity(), NOW) is home


@pytest.mark.asyncio
async def test_at_home_the_grace_period_still_comes_first(harness: _Harness) -> None:
    harness.everybody_home = False
    await harness.raised()
    harness.at_home(NOW + AUTO_SEARCH_GRACE_S - 120)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S - 60)
    assert harness.resolver.calls == []

    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await harness.finish()
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_an_issue_needs_a_search_at_home_that_found_nothing(
    harness: _Harness,
) -> None:
    harness.everybody_home = False
    harness.resolver.report = {"result": RESULT_NO_MATCH}
    await harness.raised()
    harness.away(NOW + AUTO_SEARCH_GRACE_S)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert harness.issues == {}

    back = NOW + DAY
    harness.at_home(back - 600)
    await harness.tick(back)
    assert await harness.finish() == []
    assert set(harness.issues) == {ISSUE_ID}


@pytest.mark.asyncio
async def test_targets_that_arrive_later_start_the_search(harness: _Harness) -> None:
    harness.resolver.targets = 0
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert harness.resolver.calls == []

    harness.resolver.targets = 3
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    await harness.finish()
    assert len(harness.resolver.calls) == 1


# --- The search ----------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_first_search_is_short_and_compares_every_target(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [
        _identity(),
        _identity(identity_key=bytes(32)),
        _identity(OTHER, pair_date=NOW - 400 * DAY),
    ]
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await harness.finish()

    identities, options = harness.resolver.calls[0]
    # Every candidate identity of the device, and of that device only.
    assert [identity.registry_id for identity in identities] == [DEVICE, DEVICE]
    # Outwards from the expectation and the anchors, for half a minute.
    assert options == {
        "ahead_days": AUTO_SEARCH_AHEAD_DAYS,
        "time_budget_seconds": AUTO_SEARCH_SHORT_BUDGET_S,
        "min_rssi": None,
        "heard_since": None,
        "automatic": True,
    }
    assert AUTO_SEARCH_AHEAD_DAYS == SEARCH_AHEAD_MAX_DAYS
    assert AUTO_SEARCH_SHORT_BUDGET_S == 60.0


@pytest.mark.asyncio
async def test_the_requested_search_is_full_and_compares_only_near_targets(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 600)
    await harness.after_wait(failed_at + 600)
    await harness.finish()

    # Only what was heard since the request, and near.
    _identities, options = harness.resolver.calls[1]
    assert options == {
        "ahead_days": AUTO_SEARCH_AHEAD_DAYS,
        "time_budget_seconds": AUTO_SEARCH_FULL_MIN_BUDGET_S,
        "min_rssi": AUTO_SEARCH_NEAR_MIN_RSSI,
        "heard_since": failed_at + 600,
        "automatic": True,
    }
    assert AUTO_SEARCH_FULL_MIN_BUDGET_S == 24 * 3600
    assert AUTO_SEARCH_NEAR_MIN_RSSI == -70
    assert harness.resolver.target_filters[-1] == AUTO_SEARCH_NEAR_MIN_RSSI
    assert harness.resolver.target_since[-1] == failed_at + 600


@pytest.mark.asyncio
async def test_the_requested_search_waits_for_a_near_target(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    # Trackers of other accounts are heard, but none next to a scanner.
    harness.resolver.targets = 5
    harness.resolver.near_targets = 0
    await harness.search.async_request_retry(DEVICE, now=failed_at + 600)
    await harness.tick(failed_at + 3600)
    assert len(harness.resolver.calls) == 1

    harness.resolver.near_targets = 1
    await harness.tick(failed_at + 3660)
    await harness.finish()
    assert len(harness.resolver.calls) == 2


@pytest.mark.asyncio
async def test_a_found_clock_closes_the_event_with_one_warning(
    harness: _Harness, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger=MODULE_LOGGER)
    harness.resolver.report = {
        "result": RESULT_MATCH,
        "offset_seconds": 3_000_000,
        "direction": "ahead",
        "counters_checked": 12,
        "duration_s": 0.4,
        "counter": 3_100_000_000,
    }
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_FOUND]

    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["event"] is None
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert DEVICE in message
    assert "offset=3000000s (ahead)" in message
    assert "duration=0.4s" in message
    # No key and no counter the EIDs could be derived with.
    everything = caplog.text
    assert EIK.hex() not in everything
    assert "3100000000" not in everything

    # Nothing searches again.
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 3600)
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_the_start_of_a_search_is_logged_at_info(
    harness: _Harness, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=MODULE_LOGGER)
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S - 1)
    assert caplog.records == []

    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    started = [r for r in caplog.records if "started" in r.getMessage()]
    assert len(started) == 1
    assert started[0].levelno == logging.INFO
    message = started[0].getMessage()
    assert DEVICE in message
    assert f"trigger={TRIGGER_PAIR_DATE}," in message
    assert "requested again" not in message
    assert EIK.hex() not in caplog.text
    await harness.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("result", [RESULT_NO_MATCH, RESULT_TIME_BUDGET_EXHAUSTED])
async def test_a_search_that_finds_nothing_is_not_repeated(
    harness: _Harness, result: str
) -> None:
    harness.resolver.report = {"result": result, "counters_checked": 4_194_304}
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]

    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_NOT_FOUND
    assert _Store.payload["devices"][DEVICE]["event"]["state"] == STATE_NOT_FOUND

    for later in (60, 3600, AUTO_SEARCH_WAIT_LIMIT_S * 2):
        await harness.tick(NOW + AUTO_SEARCH_GRACE_S + later)
    assert len(harness.resolver.calls) == 1
    # A failed event is kept: it is what a later retry on request refers to.
    assert harness.search.event_for(DEVICE) is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("result", [RESULT_NO_TARGETS, "busy", "cancelled", "no_eik"])
async def test_a_search_that_did_not_run_leaves_the_event_open(
    harness: _Harness, result: str
) -> None:
    harness.resolver.report = {"result": result}
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_DEFERRED]

    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_PENDING
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    await harness.finish()
    assert len(harness.resolver.calls) == 2


@pytest.mark.asyncio
async def test_a_search_that_keeps_not_running_backs_off(harness: _Harness) -> None:
    harness.resolver.report = {"result": "no_eik"}
    await harness.raised()
    start = NOW + AUTO_SEARCH_GRACE_S
    # Tried at once, again after one look, then after 2, 4, ... looks.
    expected = {0: 1, 60: 2, 120: 2, 180: 3, 360: 3, 420: 4}
    for offset, calls in expected.items():
        await harness.tick(start + offset)
        await harness.finish()
        assert len(harness.resolver.calls) == calls, offset

    # A search that runs again ends the backoff.
    harness.resolver.report = {"result": RESULT_NO_MATCH}
    await harness.tick(start + 420 + 480)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert harness.search._deferrals == {}


def test_the_backoff_is_capped() -> None:
    assert clock_auto_search.AUTO_SEARCH_DEFER_BACKOFF_S == 60
    assert clock_auto_search.AUTO_SEARCH_DEFER_BACKOFF_MAX_S == 3600


@pytest.mark.asyncio
async def test_an_error_of_the_search_backs_off_as_well(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[int] = []

    async def _raise(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        calls.append(1)
        raise RuntimeError("worker failed")

    monkeypatch.setattr(harness.resolver, "async_recover_beacon_clock", _raise)
    await harness.raised()
    start = NOW + AUTO_SEARCH_GRACE_S
    for offset in (0, 60, 120):
        await harness.tick(start + offset)
        await harness.finish()
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_an_error_of_the_search_leaves_the_event_open(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _raise(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("worker failed")

    monkeypatch.setattr(harness.resolver, "async_recover_beacon_clock", _raise)
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_DEFERRED]
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_PENDING


@pytest.mark.asyncio
async def test_one_search_at_a_time_oldest_event_first(harness: _Harness) -> None:
    harness.resolver.identities = [_identity(OTHER)]
    await harness.search.async_start()
    await harness.tick(NOW)
    harness.resolver.identities = [_identity(OTHER), _identity(DEVICE)]
    await harness.tick(NOW + 60)

    harness.resolver.gate = asyncio.Event()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    await asyncio.sleep(0)
    assert [call[0][0].registry_id for call in harness.resolver.calls] == [OTHER]
    assert harness.search.search_task is not None

    # While it runs, nothing else starts.
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 120)
    await asyncio.sleep(0)
    assert len(harness.resolver.calls) == 1

    harness.resolver.gate.set()
    await harness.finish()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 180)
    await harness.finish()
    assert [call[0][0].registry_id for call in harness.resolver.calls] == [
        OTHER,
        DEVICE,
    ]


@pytest.mark.asyncio
async def test_a_search_of_the_action_is_not_joined(harness: _Harness) -> None:
    await harness.raised()
    harness.resolver.running = True
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    # A search that was started would have called the resolver by now.
    await asyncio.sleep(0)
    assert await harness.finish() == []
    assert harness.resolver.calls == []

    harness.resolver.running = False
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    await harness.finish()
    assert len(harness.resolver.calls) == 1


# --- The option ----------------------------------------------------------------


@pytest.mark.asyncio
async def test_switched_off_remembers_nothing_and_switched_on_counts_recent_dates(
    harness: _Harness,
) -> None:
    # Off (the default): the instance looks anyway, but remembers no date.
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.search.async_start()
    await harness.tick(NOW)
    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload is None

    # Switched on later, as the README says: a recent pairing counts as new.
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = True
    await harness.tick(NOW + 60)
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date == PAIR_DATE
    assert _Store.payload["devices"][DEVICE]["pair_date"] == PAIR_DATE


@pytest.mark.asyncio
async def test_switching_off_drops_an_open_event(harness: _Harness) -> None:
    await harness.raised()
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert harness.search.event_for(DEVICE) is None
    assert harness.resolver.calls == []


@pytest.mark.asyncio
async def test_switching_off_drops_a_failed_event_with_its_issue(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    assert set(harness.issues) == {ISSUE_ID}
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(failed_at + 60)
    assert harness.search.event_for(DEVICE) is None
    assert harness.issues == {}
    assert _Store.payload["devices"][DEVICE]["event"] is None


@pytest.mark.asyncio
async def test_the_fix_flow_says_so_when_the_search_is_switched_off(
    harness: _Harness,
) -> None:
    await harness.not_found()
    # Switched off between two looks: the issue is still there.
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    assert set(harness.issues) == {ISSUE_ID}

    done = await harness.flow().async_step_confirm({})
    assert done["type"] == "abort" and done["reason"] == "automatic_search_off"
    assert harness.issues == {}
    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["event"] is None
    assert len(harness.resolver.calls) == 1
    # Asked once more: nothing is left to repair.
    retry = await harness.search.async_request_retry(DEVICE)
    assert retry == clock_auto_search.RETRY_NOTHING_TO_REPAIR


@pytest.mark.asyncio
async def test_the_fix_flow_keeps_the_issue_before_the_state_is_loaded(
    harness: _Harness,
) -> None:
    # Not started yet: the stored events are not known.
    assert await harness.search.async_request_retry(DEVICE) == RETRY_NOT_LOADED
    done = await harness.flow().async_step_confirm({})
    assert done["type"] == "abort" and done["reason"] == "integration_not_loaded"
    assert harness.resolver.calls == []


@pytest.mark.asyncio
async def test_the_fix_flow_keeps_the_issue_after_a_stop(harness: _Harness) -> None:
    await harness.not_found()
    harness.search.stop()
    done = await harness.flow().async_step_confirm({})
    assert done["type"] == "abort" and done["reason"] == "integration_not_loaded"
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_NOT_FOUND
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_off_is_the_default_and_an_unknown_entry_is_off(
    harness: _Harness,
) -> None:
    assert clock_auto_search.DEFAULT_AUTOMATIC_CLOCK_SEARCH is False
    harness.resolver.identities = [
        _identity(),
        _identity(OTHER, config_entry_id="gone"),
    ]
    await harness.search.async_start()
    await harness.tick(NOW)
    assert harness.search.event_for(DEVICE) is not None
    assert harness.search.event_for(OTHER) is None


@pytest.mark.asyncio
async def test_an_entry_without_the_option_raises_nothing(
    harness: _Harness,
) -> None:
    # An entry set up before the option existed, or never changed: off.
    del harness.options[OPT_AUTOMATIC_CLOCK_SEARCH]
    await harness.search.async_start()
    await harness.tick(NOW)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert harness.search.event_for(DEVICE) is None
    assert await harness.finish() == []
    assert harness.issues == {}


def test_a_new_entry_gets_the_search_switched_off() -> None:
    from custom_components.googlefindmy.const import (  # noqa: PLC0415
        DEFAULT_OPTIONS,
    )

    assert DEFAULT_OPTIONS[OPT_AUTOMATIC_CLOCK_SEARCH] is False


# --- Restart and lifecycle -----------------------------------------------------


@pytest.mark.asyncio
async def test_an_open_event_survives_a_restart(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    await harness.raised()
    stored = _Store.payload

    restarted = _Harness(monkeypatch)
    _Store.payload = stored
    await restarted.search.async_start()
    event = restarted.search.event_for(DEVICE)
    assert event is not None and event.created == NOW

    await restarted.tick(NOW + AUTO_SEARCH_GRACE_S)
    await restarted.finish()
    assert len(restarted.resolver.calls) == 1


def test_malformed_stored_state_is_left_out() -> None:
    assert records_from_stored(None) == {}
    assert records_from_stored({"devices": []}) == {}
    records = records_from_stored(
        {
            "devices": {
                "a": {"pair_date": PAIR_DATE, "event": None},
                "b": {"pair_date": "soon", "event": {"trigger": "moon"}},
                "c": "nothing",
                "d": {
                    "pair_date": True,
                    "event": {
                        "trigger": TRIGGER_PAIR_DATE,
                        "created": NOW,
                        "state": STATE_NOT_FOUND,
                        "pair_date": PAIR_DATE,
                    },
                },
            }
        }
    )
    assert set(records) == {"a", "b", "d"}
    assert records["a"].pair_date == PAIR_DATE and records["a"].event is None
    assert records["b"].pair_date is None and records["b"].event is None
    assert records["d"].pair_date is None
    assert records["d"].event is not None
    assert records["d"].event.state == STATE_NOT_FOUND


@pytest.mark.asyncio
async def test_nothing_happens_before_the_state_is_loaded(harness: _Harness) -> None:
    await harness.tick(NOW)
    assert harness.search.event_for(DEVICE) is None
    assert _Store.saves == 0


@pytest.mark.asyncio
async def test_start_is_idempotent_and_stop_cancels_the_search(
    harness: _Harness,
) -> None:
    await asyncio.gather(harness.search.async_start(), harness.search.async_start())
    assert len(harness.intervals) == 1
    assert harness.intervals[0].total_seconds() == clock_auto_search.AUTO_SEARCH_TICK_S

    await harness.tick(NOW)
    harness.resolver.gate = asyncio.Event()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await asyncio.sleep(0)
    task = harness.search.search_task
    assert task is not None

    harness.search.stop()
    assert harness.unsubscribed == 1
    assert harness.search.search_task is None
    with pytest.raises(asyncio.CancelledError):
        await task
    # The event was not closed by the cancelled search.
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_PENDING


@pytest.mark.asyncio
async def test_the_release_can_wait_for_the_search_that_stop_cancelled(
    harness: _Harness,
) -> None:
    """``stop`` only cancels; the wait returns once the search has ended."""
    await harness.search.async_start()
    await harness.tick(NOW)
    harness.resolver.gate = asyncio.Event()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await asyncio.sleep(0)
    task = harness.search.search_task
    assert task is not None

    harness.search.stop()
    assert not task.done()
    await harness.search.async_wait_stopped()
    assert task.cancelled()


@pytest.mark.asyncio
async def test_waiting_without_a_cancelled_search_returns_at_once(
    harness: _Harness,
) -> None:
    await harness.search.async_start()
    harness.search.stop()
    await asyncio.wait_for(harness.search.async_wait_stopped(), timeout=1)


# --- The repair issue ----------------------------------------------------------

ISSUE_ID = f"beacon_clock_not_found_{DEVICE}"


@pytest.mark.asyncio
async def test_a_search_that_finds_nothing_raises_one_fixable_issue(
    harness: _Harness,
) -> None:
    await harness.not_found()

    assert set(harness.issues) == {ISSUE_ID}
    issue = harness.issues[ISSUE_ID]
    assert issue["is_fixable"] is True
    assert issue["is_persistent"] is True
    assert issue["severity"] is clock_auto_search.ir.IssueSeverity.WARNING
    # After the short search a request, not a finding.
    assert issue["translation_key"] == "beacon_clock_near_scanner"
    # The Repairs UI names the device as the user does; the data carries the id.
    assert issue["translation_placeholders"] == {
        "device": "Keys",
        "targets": "0",
        "hours": "2",
    }
    assert issue["data"] == {"device_id": DEVICE}


@pytest.mark.asyncio
async def test_a_found_clock_raises_no_issue(harness: _Harness) -> None:
    harness.resolver.report = {"result": RESULT_MATCH}
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await harness.finish()
    assert harness.issues == {}


@pytest.mark.asyncio
async def test_the_fix_flow_requests_exactly_one_more_search(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    flow = harness.flow()

    form = await flow.async_step_init()
    assert form["type"] == "form" and form["step_id"] == "confirm"
    # The step text uses the issue's placeholders as well; the form passes
    # them, as ``ConfirmRepairFlow`` does.
    placeholders = harness.issues[ISSUE_ID]["translation_placeholders"]
    assert form["description_placeholders"] == placeholders
    assert placeholders["device"] == "Keys"
    assert set(placeholders) == {"device", "targets", "hours"}
    assert len(harness.resolver.calls) == 1

    # Requested: the issue stays open (abort), the search starts without a
    # grace period, a rotation and its jitter later, because targets are there.
    done = await flow.async_step_confirm({})
    assert done["type"] == "abort" and done["reason"] == "search_requested"
    assert len(harness.resolver.calls) == 1
    await harness.after_wait()
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert len(harness.resolver.calls) == 2
    assert set(harness.issues) == {ISSUE_ID}

    # Again nothing: not found once more, now a finding, and nothing
    # repeats it.
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry, event.full) == (STATE_NOT_FOUND, False, True)
    assert harness.issues[ISSUE_ID]["translation_key"] == "beacon_clock_not_found"
    for later in (60, 3600, AUTO_SEARCH_WAIT_LIMIT_S * 2):
        await harness.tick(failed_at + later)
    assert len(harness.resolver.calls) == 2


@pytest.mark.asyncio
async def test_a_requested_search_that_finds_the_clock_closes_the_issue(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    failed_at = await harness.not_found()
    monkeypatch.setattr(clock_auto_search.time, "time", lambda: float(failed_at + 600))
    harness.resolver.report = {"result": RESULT_MATCH, "offset_seconds": 5}

    done = await harness.flow().async_step_confirm({})
    assert done["reason"] == "search_requested"
    await harness.after_wait()
    assert await harness.finish() == [clock_auto_search.OUTCOME_FOUND]

    assert harness.issues == {}
    assert harness.search.event_for(DEVICE) is None


@pytest.mark.asyncio
async def test_a_requested_search_waits_for_targets_and_falls_back(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    harness.resolver.targets = 0
    requested_at = failed_at + 600
    retry = await harness.search.async_request_retry(DEVICE, now=requested_at)
    assert retry == RETRY_REQUESTED

    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry, event.created) == (
        STATE_PENDING,
        True,
        requested_at,
    )
    # A second request while it waits changes nothing.
    retry = await harness.search.async_request_retry(DEVICE, now=requested_at + 60)
    assert retry == RETRY_REQUESTED
    assert event.created == requested_at
    assert len(harness.resolver.calls) == 1

    # It waits 48 hours, to the second.
    await harness.tick(requested_at + AUTO_SEARCH_WAIT_LIMIT_S)
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_PENDING, True)

    # It could not run in time: as before the request, issue still open.
    await harness.tick(requested_at + AUTO_SEARCH_WAIT_LIMIT_S + 1)
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    assert set(harness.issues) == {ISSUE_ID}
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_a_match_of_the_regular_lookup_closes_the_issue(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=failed_at + 60)
    await harness.tick(failed_at + 120)

    assert harness.issues == {}
    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["event"] is None


@pytest.mark.asyncio
async def test_a_new_provisioning_replaces_the_failed_event_and_its_issue(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    harness.resolver.identities = [_identity(pair_date=failed_at + 60)]
    await harness.tick(failed_at + 120)

    assert harness.issues == {}
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.pair_date) == (STATE_PENDING, failed_at + 60)


@pytest.mark.asyncio
async def test_a_device_that_left_the_registry_takes_its_issue_along(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    # Merely absent from a refresh: kept.
    harness.resolver.identities = []
    await harness.tick(failed_at + 60)
    assert set(harness.issues) == {ISSUE_ID}

    del harness.devices[DEVICE]
    await harness.tick(failed_at + 120)
    assert harness.issues == {}
    assert harness.search.event_for(DEVICE) is None
    assert DEVICE not in _Store.payload["devices"]


@pytest.mark.asyncio
async def test_the_fix_flow_dismisses_an_issue_with_nothing_left_to_repair(
    harness: _Harness,
) -> None:
    await harness.search.async_start()
    # No failed event for the device (found meanwhile, or never searched).
    done = await harness.flow().async_step_confirm({})
    assert done["type"] == "create_entry"
    done = await harness.flow(None).async_step_confirm({})
    assert done["type"] == "create_entry"
    assert harness.resolver.calls == []


@pytest.mark.asyncio
async def test_the_fix_flow_keeps_the_issue_while_the_integration_is_unloaded(
    harness: _Harness,
) -> None:
    await harness.not_found()
    harness.hass.data[DOMAIN].pop(DATA_CLOCK_AUTO_SEARCH)
    done = await harness.flow().async_step_confirm({})
    assert done["type"] == "abort" and done["reason"] == "integration_not_loaded"
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_the_fix_flow_factory_maps_the_issue_to_its_flow() -> None:
    flow = await repairs.async_create_fix_flow(
        SimpleNamespace(), ISSUE_ID, {"device_id": DEVICE}
    )
    assert isinstance(flow, repairs.BeaconClockSearchRepairFlow)
    assert flow._device_id == DEVICE
    flow = await repairs.async_create_fix_flow(SimpleNamespace(), ISSUE_ID, None)
    assert isinstance(flow, repairs.BeaconClockSearchRepairFlow)
    assert flow._device_id is None


def test_the_device_label_falls_back_to_the_id(harness: _Harness) -> None:
    assert clock_auto_search.device_label(harness.hass, DEVICE) == "Keys"
    assert clock_auto_search.device_label(harness.hass, OTHER) == "Tracker two"
    assert clock_auto_search.device_label(harness.hass, "unknown") == "unknown"


@pytest.mark.asyncio
async def test_the_issue_texts_exist_in_english_and_german() -> None:
    import json  # noqa: PLC0415
    from pathlib import Path  # noqa: PLC0415

    base = Path(clock_auto_search.__file__).parent
    for name in ("strings.json", "translations/en.json", "translations/de.json"):
        issues = json.loads((base / name).read_text(encoding="utf-8"))["issues"]
        for key in (
            "beacon_clock_not_found",
            "beacon_clock_near_scanner",
            "beacon_clock_searching",
        ):
            issue = issues[key]
            assert "{device}" in issue["title"]
            flow = issue["fix_flow"]
            assert "{device}" in flow["step"]["confirm"]["description"]
            assert "{device}" in flow["step"]["stop"]["description"]
            assert set(flow["abort"]) == ABORT_REASONS
    english = json.loads((base / "strings.json").read_text(encoding="utf-8"))
    german = json.loads((base / "translations/de.json").read_text(encoding="utf-8"))
    assert (
        english["issues"]["beacon_clock_not_found"]["title"]
        != german["issues"]["beacon_clock_not_found"]["title"]
    )


@pytest.mark.asyncio
async def test_a_tracker_that_stops_being_matched_raises_nothing(
    harness: _Harness,
) -> None:
    # Matched before, silent for days, at home, foreign trackers in range.
    harness.resolver.identities = [_identity(pair_date=NOW - 400 * DAY)]
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=NOW - 60)
    harness.resolver.targets = 10
    await harness.search.async_start()
    for later in (0, 3 * 3600, DAY, 3 * DAY):
        await harness.tick(NOW + later)
    assert harness.search.event_for(DEVICE) is None
    assert harness.resolver.calls == []
    assert harness.issues == {}


# --- Budget, lifecycle, removal ------------------------------------------------


@pytest.mark.asyncio
async def test_a_full_search_that_ran_out_of_time_is_no_finding(
    harness: _Harness,
) -> None:
    await harness.not_found()
    harness.resolver.report = {"result": RESULT_TIME_BUDGET_EXHAUSTED}

    done = await harness.flow().async_step_confirm({})
    assert done["reason"] == "search_requested"
    await harness.after_wait()
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]

    # The counter was not covered: the request stands, no finding.
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry, event.full) == (STATE_NOT_FOUND, False, False)
    assert harness.issues[ISSUE_ID]["translation_key"] == "beacon_clock_near_scanner"


def test_the_key_series_count_keys_and_component_series() -> None:
    one = _identity()
    same = _identity(canonical_id="account:other-row")
    other = _identity(identity_key=b"\x02" * 32)
    assert clock_auto_search.key_series([]) == 1
    assert clock_auto_search.key_series([one, same]) == 1
    assert clock_auto_search.key_series([one, same, other]) == 2


@pytest.mark.parametrize(("components", "series"), [(None, 1), (1, 1), (2, 6)])
def test_a_device_with_components_has_six_series_per_key(
    components: int | None, series: int
) -> None:
    # The resolver searches the identity key and, for a device with several
    # components, one series per measured component row as well.
    from custom_components.googlefindmy.FMDNCrypto.eid_generator import (  # noqa: PLC0415
        MEASURED_COMPONENT_ROWS,
    )

    assert len(MEASURED_COMPONENT_ROWS) == 5
    one = _identity(trackable_components=components)
    other = _identity(identity_key=b"\x02" * 32, trackable_components=components)
    assert clock_auto_search.key_series([one]) == series
    assert clock_auto_search.key_series([one, other]) == 2 * series


def test_the_full_search_is_estimated_from_the_measured_rate() -> None:
    windows = clock_auto_search.AUTO_SEARCH_COUNTER_WINDOWS
    assert windows == 4_194_304
    one = _identity()
    earbuds = _identity(trackable_components=3)
    # Measured on this machine: all series of the device together.
    assert clock_auto_search.full_search_seconds([earbuds], 400.0) == windows / 400
    # Not measured: the reference rate per key series.
    reference = clock_auto_search.AUTO_SEARCH_REFERENCE_RATE
    assert reference == 590.0
    assert clock_auto_search.full_search_seconds([one]) == windows / reference
    assert clock_auto_search.full_search_seconds([earbuds], None) == pytest.approx(
        6 * windows / reference
    )
    assert clock_auto_search.full_search_seconds([one], 0.0) == windows / reference


def test_the_full_search_may_run_twice_the_estimate_and_at_least_a_day() -> None:
    one = _identity()
    windows = clock_auto_search.AUTO_SEARCH_COUNTER_WINDOWS
    # A fast machine: the day.
    assert clock_auto_search.full_search_budget([one], 4000.0) == 86400
    # A slow one: twice its estimate.
    assert clock_auto_search.full_search_budget([one], 20.0) == 2 * windows / 20


@pytest.mark.parametrize(
    ("rate", "hours"),
    [(4_194_304 / 3600, 1), (4_194_304 / 3601, 2), (300.0, 4), (50_000.0, 1)],
)
def test_the_expected_hours_round_up_and_are_at_least_one(
    rate: float, hours: int
) -> None:
    assert clock_auto_search.full_search_hours([_identity()], rate) == hours


@pytest.mark.parametrize(
    ("report", "rate"),
    [
        ({"counters_checked": 34_200, "duration_s": 30.0}, 1140.0),
        ({"counters_checked": 1000, "duration_s": 3}, 333.3),
        ({"counters_checked": 0, "duration_s": 30.0}, None),
        ({"counters_checked": 100, "duration_s": 0.0}, None),
        ({"counters_checked": True, "duration_s": 30.0}, None),
        ({"counters_checked": 100, "duration_s": True}, None),
        ({"counters_checked": "100", "duration_s": 30.0}, None),
        ({"counters_checked": 100, "duration_s": "30"}, None),
        ({}, None),
    ],
)
def test_the_rate_is_read_from_a_search_report(
    report: dict[str, Any], rate: float | None
) -> None:
    assert clock_auto_search.search_rate(report) == rate


@pytest.mark.asyncio
async def test_the_full_search_gets_twice_the_time_the_short_one_suggests(
    harness: _Harness,
) -> None:
    # A slow machine: the short search checked 600 windows in 30 seconds.
    harness.resolver.report = {
        "result": RESULT_NO_MATCH,
        "counters_checked": 600,
        "duration_s": 30.0,
    }
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await harness.finish()
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.rate == 20.0
    windows = clock_auto_search.AUTO_SEARCH_COUNTER_WINDOWS
    # The request names the hours of the full search on this machine.
    hours = harness.issues[ISSUE_ID]["translation_placeholders"]["hours"]
    assert hours == str(-(-windows // (20 * 3600)))

    await harness.flow().async_step_confirm({})
    await harness.after_wait()
    await harness.finish()
    _identities, options = harness.resolver.calls[-1]
    assert options["time_budget_seconds"] == pytest.approx(2 * windows / 20)


@pytest.mark.asyncio
async def test_a_stop_while_loading_arms_no_timer(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()

    async def _slow_load(_self: Any) -> Any:
        await gate.wait()
        return None

    monkeypatch.setattr(_Store, "async_load", _slow_load)
    start = asyncio.create_task(harness.search.async_start())
    await asyncio.sleep(0)
    # Released while the stored state was still loading.
    harness.search.stop()
    gate.set()
    await start

    assert harness.intervals == []


@pytest.mark.asyncio
async def test_the_removal_of_the_last_entry_deletes_issues_and_stores(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness.issues.update(
        {ISSUE_ID: {}, f"beacon_clock_not_found_{OTHER}": {}, "other_issue": {}}
    )
    monkeypatch.setattr(
        clock_auto_search.ir,
        "async_get",
        lambda _hass: SimpleNamespace(
            issues={(DOMAIN, issue_id): None for issue_id in harness.issues}
            | {("other_domain", ISSUE_ID): None}
        ),
    )
    removed: list[str] = []

    class _RemovableStore(_Store):
        def __init__(self, _hass: Any, _version: int, key: str) -> None:
            self.key = key

        async def async_remove(self) -> None:
            removed.append(self.key)

    monkeypatch.setattr(clock_auto_search, "Store", _RemovableStore)

    await clock_auto_search.async_remove_clock_search_data(harness.hass)

    assert set(harness.issues) == {"other_issue"}
    # The anchor store is the resolver's (``async_remove_clock_anchors``).
    assert removed == [clock_auto_search.AUTO_SEARCH_STORAGE_KEY]


@pytest.mark.asyncio
async def test_a_result_does_not_close_an_event_raised_during_the_search(
    harness: _Harness,
) -> None:
    harness.resolver.report = {"result": RESULT_MATCH}
    harness.resolver.gate = asyncio.Event()
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await asyncio.sleep(0)
    assert harness.search.search_task is not None

    # Provisioned again while the search runs: a new event replaces the old.
    later = NOW + AUTO_SEARCH_GRACE_S + 60
    harness.resolver.identities = [_identity(pair_date=later - 30)]
    await harness.tick(later)
    replaced = harness.search.event_for(DEVICE)
    assert replaced is not None and replaced.pair_date == later - 30

    # The search of the replaced event is cancelled; the new event waits for
    # a search of its own.
    assert await harness.finish() == [CANCELLED]
    assert harness.search.event_for(DEVICE) is replaced
    assert replaced.state == STATE_PENDING


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("other_source", "other_disabled", "removed"),
    [
        pytest.param(None, None, True, id="last entry"),
        pytest.param("ignore", None, True, id="an ignored entry remains"),
        pytest.param("user", None, False, id="another entry remains"),
        pytest.param("user", "user", False, id="a disabled entry remains"),
    ],
)
async def test_the_removal_of_an_entry_keeps_the_data_for_remaining_entries(
    monkeypatch: pytest.MonkeyPatch,
    issue_registry_capture: Any,
    other_source: str | None,
    other_disabled: str | None,
    removed: bool,
) -> None:
    """``async_remove_entry`` removes the clock search data with the last entry.

    An ignored entry of the domain holds no devices and does not count.
    """
    import custom_components.googlefindmy as integration  # noqa: PLC0415

    calls: list[Any] = []

    async def _remove_data(hass: Any) -> None:
        calls.append(hass)

    async def _no_fcm_release(_hass: Any, _entry: Any = None) -> None:
        return None

    monkeypatch.setattr(integration, "async_remove_clock_search_data", _remove_data)
    monkeypatch.setattr(integration, "_async_release_shared_fcm", _no_fcm_release)
    monkeypatch.setattr(integration, "_unregister_instance", lambda _entry_id: None)

    entry = make_config_entry(entry_id="entry-remove", title="Removed")
    entries = [entry]
    if other_source is not None:
        entries.append(
            make_config_entry(
                entry_id="entry-other", source=other_source, disabled_by=other_disabled
            )
        )
    hass = SimpleNamespace(
        data={DOMAIN: {"entries": {}, "device_owner_index": {}}},
        config=SimpleNamespace(components=set()),
        config_entries=SimpleNamespace(
            async_entries=lambda domain=None: (
                list(entries) if domain in (None, DOMAIN) else []
            )
        ),
    )

    await integration.async_remove_entry(hass, entry)

    assert calls == ([hass] if removed else [])


# --- A running search ends with its event ----------------------------------------


async def _requested_full_search(harness: _Harness) -> tuple[int, asyncio.Task[Any]]:
    """Let the short search fail, request the full one and hold it running."""
    failed_at = await harness.not_found()
    harness.resolver.gate = asyncio.Event()
    retry = await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    assert retry == RETRY_REQUESTED
    await harness.after_wait(failed_at + 60)
    await asyncio.sleep(0)
    task = harness.search.search_task
    assert task is not None
    assert harness.resolver.calls[-1][1]["min_rssi"] == AUTO_SEARCH_NEAR_MIN_RSSI
    return failed_at, task


@pytest.mark.asyncio
async def test_a_match_of_the_regular_lookup_cancels_the_full_search(
    harness: _Harness,
) -> None:
    failed_at, _task = await _requested_full_search(harness)
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=failed_at + 90)
    await harness.tick(failed_at + 120)

    assert await harness.finish() == [CANCELLED]
    assert harness.search.search_task is None
    assert harness.search.event_for(DEVICE) is None
    assert harness.issues == {}


@pytest.mark.asyncio
async def test_switching_off_cancels_the_full_search(harness: _Harness) -> None:
    failed_at, _task = await _requested_full_search(harness)
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(failed_at + 120)

    assert await harness.finish() == [CANCELLED]
    assert harness.search.event_for(DEVICE) is None
    assert harness.issues == {}


@pytest.mark.asyncio
async def test_a_device_that_left_the_registry_cancels_its_search(
    harness: _Harness,
) -> None:
    failed_at, _task = await _requested_full_search(harness)
    harness.resolver.identities = []
    del harness.devices[DEVICE]
    await harness.tick(failed_at + 120)

    assert await harness.finish() == [CANCELLED]
    assert harness.search.event_for(DEVICE) is None


@pytest.mark.asyncio
async def test_the_end_of_another_event_leaves_the_search_running(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [_identity(OTHER), _identity(DEVICE)]
    await harness.search.async_start()
    await harness.tick(NOW)
    task = await harness.searching(NOW + AUTO_SEARCH_GRACE_S)
    running_for = harness.resolver.calls[-1][0][0].registry_id

    other = OTHER if running_for == DEVICE else DEVICE
    harness.resolver.sightings[other] = SimpleNamespace(observed_at=NOW + 60)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    assert harness.search.event_for(other) is None
    assert harness.search.search_task is task

    harness.resolver.gate.set()
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]


@pytest.mark.asyncio
async def test_a_running_full_search_is_not_cut_off_by_the_wait_limit(
    harness: _Harness,
) -> None:
    failed_at, task = await _requested_full_search(harness)
    await harness.tick(failed_at + 60 + AUTO_SEARCH_WAIT_LIMIT_S + 1)
    assert harness.search.search_task is task
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.retry is True

    harness.resolver.gate.set()
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]


# --- Stop while a look is in flight ----------------------------------------------


@pytest.mark.asyncio
async def test_a_stop_during_the_write_of_a_tick_starts_no_search(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    await harness.raised()
    gate = asyncio.Event()
    entered = asyncio.Event()
    original_save = _Store.async_save

    async def _slow_save(self: Any, payload: Any) -> None:
        entered.set()
        await gate.wait()
        await original_save(self, payload)

    monkeypatch.setattr(_Store, "async_save", _slow_save)
    # A second device appears, so the tick writes before it would search.
    harness.resolver.identities = [_identity(), _identity(OTHER)]
    tick = asyncio.create_task(harness.tick(NOW + AUTO_SEARCH_GRACE_S))
    await entered.wait()
    harness.search.stop()
    gate.set()
    await tick

    assert harness.search.search_task is None
    assert harness.tasks == []
    assert harness.resolver.calls == []

    # Stopped: no tick and no write any more.
    saves = _Store.saves
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    await harness.search._async_save()
    assert _Store.saves == saves
    assert harness.resolver.calls == []


# --- Paths that keep the search safe when its surroundings fail ------------------


@pytest.mark.asyncio
async def test_the_timer_looks_at_the_events(harness: _Harness) -> None:
    # The interval callback reads the current time itself.
    pair_date = int(time.time()) - 2 * DAY
    harness.resolver.identities = [_identity(pair_date=pair_date)]
    await harness.search.async_start()
    assert len(harness.timer_actions) == 1

    await harness.timer_actions[0](datetime.now(UTC))

    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date == pair_date


@pytest.mark.asyncio
async def test_a_store_that_cannot_be_read_starts_empty(
    harness: _Harness,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def _unreadable(_self: Any) -> Any:
        raise OSError("unreadable")

    monkeypatch.setattr(_Store, "async_load", _unreadable)
    with caplog.at_level(logging.WARNING, logger=MODULE_LOGGER):
        await harness.search.async_start()

    assert [record.getMessage() for record in caplog.records] == [
        "Automatic clock search state could not be loaded (OSError); "
        "starting without it"
    ]
    assert len(harness.intervals) == 1
    await harness.tick(NOW)
    assert harness.search.event_for(DEVICE) is not None


@pytest.mark.asyncio
async def test_a_write_that_fails_loses_no_event(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _unwritable(_self: Any, _payload: Any) -> None:
        raise OSError("read-only")

    monkeypatch.setattr(_Store, "async_save", _unwritable)
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)

    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_NOT_FOUND


@pytest.mark.asyncio
async def test_a_stored_event_without_a_pairing_date_waits_the_wait_limit(
    harness: _Harness,
) -> None:
    # A stored event whose pairing date did not survive: it cannot expire
    # with the date, so it waits as long as a request does.
    _Store.payload = {
        "devices": {
            DEVICE: {
                "pair_date": PAIR_DATE,
                "event": {
                    "trigger": TRIGGER_PAIR_DATE,
                    "created": NOW,
                    "state": STATE_PENDING,
                },
            }
        }
    }
    harness.resolver.targets = 0
    await harness.search.async_start()
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date is None

    await harness.tick(NOW + AUTO_SEARCH_WAIT_LIMIT_S)
    assert harness.search.event_for(DEVICE) is event
    await harness.tick(NOW + AUTO_SEARCH_WAIT_LIMIT_S + 1)
    assert harness.search.event_for(DEVICE) is None
    assert harness.resolver.calls == []


@pytest.mark.asyncio
async def test_a_device_without_a_config_entry_raises_no_event(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [_identity(config_entry_id=None)]
    await harness.search.async_start()
    await harness.tick(NOW)

    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload is None


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["integration data", "entries", "location reader"])
async def test_without_a_cloud_position_the_short_search_runs_but_requests_nothing(
    harness: _Harness, missing: str
) -> None:
    # Nothing tells where the device is, so it is not known to be at home:
    # the short search runs wherever the tracker is, and its failure waits.
    if missing == "integration data":
        harness.hass.data.pop(DOMAIN)
    elif missing == "entries":
        harness.hass.data[DOMAIN].pop("entries")
    else:
        harness.hass.data[DOMAIN]["entries"][ENTRY] = SimpleNamespace(
            coordinator=SimpleNamespace()
        )
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)

    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert len(harness.resolver.calls) == 1
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.short_done) == (STATE_PENDING, True)
    assert harness.issues == {}


@pytest.mark.asyncio
async def test_without_a_home_zone_the_short_search_runs_but_requests_nothing(
    harness: _Harness,
) -> None:
    harness.zones.clear()
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)

    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert len(harness.resolver.calls) == 1
    assert harness.issues == {}


@pytest.mark.asyncio
async def test_the_target_count_is_read_once_per_look(harness: _Harness) -> None:
    # Two events are ready and nothing was heard: neither starts, and the
    # count is asked for once.
    harness.resolver.identities = [_identity(), _identity(OTHER)]
    harness.resolver.targets = 0
    await harness.search.async_start()
    await harness.tick(NOW)
    assert harness.resolver.target_filters == []

    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)

    assert harness.resolver.target_filters == [None]
    assert harness.resolver.calls == []


def test_dropping_an_event_that_is_not_there_changes_nothing(
    harness: _Harness,
) -> None:
    harness.search._drop_event(DEVICE, "test")

    assert harness.search.event_for(DEVICE) is None
    assert harness.issues == {}


@pytest.mark.asyncio
async def test_an_issue_that_cannot_be_created_keeps_the_finding(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _no_issue(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("issue registry not ready")

    monkeypatch.setattr(clock_auto_search.ir, "async_create_issue", _no_issue)
    await harness.not_found()

    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_NOT_FOUND
    assert _Store.payload["devices"][DEVICE]["event"]["state"] == STATE_NOT_FOUND


@pytest.mark.asyncio
async def test_an_issue_that_cannot_be_deleted_does_not_keep_the_event(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    failed_at = await harness.not_found()

    def _no_delete(*_args: Any) -> None:
        raise RuntimeError("issue registry not ready")

    monkeypatch.setattr(clock_auto_search.ir, "async_delete_issue", _no_delete)
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(failed_at + 60)

    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["event"] is None


def test_the_device_label_is_the_id_without_a_device_registry(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _no_registry(_hass: Any) -> Any:
        raise KeyError("device_registry")

    monkeypatch.setattr(clock_auto_search.dr, "async_get", _no_registry)

    assert clock_auto_search.device_label(harness.hass, DEVICE) == DEVICE


@pytest.mark.asyncio
async def test_a_device_missing_from_one_refresh_keeps_its_event(
    harness: _Harness,
) -> None:
    # Its entry may be unloaded for a moment; the registry still knows it.
    failed_at = await harness.not_found()
    harness.resolver.identities = []
    await harness.tick(failed_at + 60)

    assert harness.search.event_for(DEVICE) is not None
    assert set(harness.issues) == {ISSUE_ID}


@pytest.mark.asyncio
async def test_nothing_is_forgotten_without_a_device_registry(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    failed_at = await harness.not_found()
    harness.resolver.identities = []
    harness.devices.pop(DEVICE)

    def _no_registry(_hass: Any) -> Any:
        raise KeyError("device_registry")

    monkeypatch.setattr(clock_auto_search.dr, "async_get", _no_registry)
    await harness.tick(failed_at + 60)

    assert harness.search.event_for(DEVICE) is not None
    assert DEVICE in _Store.payload["devices"]


@pytest.mark.asyncio
async def test_a_remembered_device_without_an_event_is_forgotten_with_the_registry(
    harness: _Harness,
) -> None:
    # An old pairing date is remembered without an event.
    harness.resolver.identities = [_identity(pair_date=NOW - 400 * DAY)]
    await harness.search.async_start()
    await harness.tick(NOW)
    assert _Store.payload["devices"][DEVICE] == {
        "pair_date": NOW - 400 * DAY,
        "event": None,
    }

    harness.resolver.identities = []
    harness.devices.pop(DEVICE)
    await harness.tick(NOW + 60)

    assert _Store.payload["devices"] == {}


@pytest.mark.asyncio
async def test_the_removal_goes_on_past_what_cannot_be_listed_or_removed(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _no_issue_registry(_hass: Any) -> Any:
        raise KeyError("issue_registry")

    monkeypatch.setattr(clock_auto_search.ir, "async_get", _no_issue_registry)
    removed: list[str] = []

    class _StuckStore(_Store):
        def __init__(self, _hass: Any, _version: int, key: str) -> None:
            self.key = key

        async def async_remove(self) -> None:
            removed.append(self.key)
            raise OSError("read-only")

    monkeypatch.setattr(clock_auto_search, "Store", _StuckStore)

    # Neither the issue registry nor the store raises out of the removal.
    await clock_auto_search.async_remove_clock_search_data(harness.hass)

    assert removed == [clock_auto_search.AUTO_SEARCH_STORAGE_KEY]


@pytest.mark.asyncio
async def test_a_stop_during_the_request_requests_nothing(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    failed_at = await harness.not_found()
    save = _Store.async_save

    async def _save_and_stop(self: _Store, payload: Any) -> None:
        await save(self, payload)
        # Released while the request was written.
        harness.search.stop()

    monkeypatch.setattr(_Store, "async_save", _save_and_stop)

    retry = await harness.search.async_request_retry(DEVICE, now=failed_at + 60)

    assert retry == RETRY_NOT_LOADED
    assert len(harness.resolver.calls) == 1
    assert harness.search.search_task is None


@pytest.mark.asyncio
async def test_a_request_for_a_tracker_matched_meanwhile_dismisses_the_issue(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    # Matched by the regular lookup since the last look.
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=failed_at + 30)

    done = await harness.flow().async_step_confirm({})

    assert done["type"] == "create_entry"
    assert harness.search.event_for(DEVICE) is None
    assert harness.issues == {}
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ending", ["stop", "switched off", "device removed", "paired again"]
)
async def test_a_report_after_its_event_ended_changes_nothing(
    harness: _Harness, ending: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A search that returns its report although it was cancelled.

    Every end of an event cancels its search, but a resolver may still
    return what it found. That report belongs to an event that is gone (or
    to an instance that was released): it closes nothing, raises no issue
    and holds no later search back.
    """
    held = asyncio.Event()

    async def _returns_after_cancel(
        identities: Sequence[DeviceIdentity], **options: Any
    ) -> dict[str, Any]:
        harness.resolver.calls.append((list(identities), options))
        try:
            await held.wait()
        except asyncio.CancelledError:
            pass
        return {"result": RESULT_MATCH, "offset_seconds": 0}

    harness.resolver.async_recover_beacon_clock = _returns_after_cancel  # type: ignore[method-assign]
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await asyncio.sleep(0)
    assert harness.search.search_task is not None
    later = NOW + AUTO_SEARCH_GRACE_S + 60
    searched = harness.search.event_for(DEVICE)

    if ending == "stop":
        harness.search.stop()
    elif ending == "switched off":
        harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
        await harness.tick(later)
    elif ending == "device removed":
        harness.resolver.identities = []
        harness.devices.pop(DEVICE)
        await harness.tick(later)
    else:
        harness.resolver.identities = [_identity(pair_date=later - 30)]
        await harness.tick(later)

    assert await harness.finish() == [clock_auto_search.OUTCOME_DEFERRED]
    # No record that the clock was found.
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []
    assert harness.issues == {}
    assert harness.search._deferrals == {}
    event = harness.search.event_for(DEVICE)
    if ending == "stop":
        assert event is searched
        assert event is not None and event.state == STATE_PENDING
    elif ending == "paired again":
        assert event is not None and event is not searched
        assert event.state == STATE_PENDING
    else:
        assert event is None


# --- Review round 2: default, lapse, future dates, findings --------------------


@pytest.mark.asyncio
async def test_a_future_pairing_date_raises_its_event_once_it_is_past(
    harness: _Harness,
) -> None:
    # Google's date lies two minutes ahead of this clock (clock skew). Once
    # it is in the past it is a recent, new pairing date like any other.
    harness.resolver.identities = [_identity(pair_date=NOW + 120)]
    await harness.search.async_start()
    await harness.tick(NOW)
    assert harness.search.event_for(DEVICE) is None
    await harness.tick(NOW + 600)
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date == NOW + 120


@pytest.mark.asyncio
async def test_a_request_lapses_with_its_pairing_date(harness: _Harness) -> None:
    harness.resolver.report = {"result": RESULT_TIME_BUDGET_EXHAUSTED}
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert harness.issues[ISSUE_ID]["translation_key"] == "beacon_clock_near_scanner"

    # The last second of a recent pairing date keeps the request.
    await harness.tick(PAIR_DATE + AUTO_SEARCH_PAIR_DATE_MAX_AGE_S)
    assert ISSUE_ID in harness.issues
    await harness.tick(PAIR_DATE + AUTO_SEARCH_PAIR_DATE_MAX_AGE_S + 1)
    assert ISSUE_ID not in harness.issues
    assert harness.search.event_for(DEVICE) is None
    # The date stays remembered: it raises nothing again.
    await harness.tick(PAIR_DATE + AUTO_SEARCH_PAIR_DATE_MAX_AGE_S + 60)
    assert harness.search.event_for(DEVICE) is None


@pytest.mark.asyncio
async def test_a_finding_does_not_lapse(harness: _Harness) -> None:
    start = await harness.not_found()
    await harness.search.async_request_retry(DEVICE, now=start + 60)
    await harness.after_wait(start + 60)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert harness.issues[ISSUE_ID]["translation_key"] == "beacon_clock_not_found"

    await harness.tick(PAIR_DATE + 365 * DAY)
    assert harness.issues[ISSUE_ID]["translation_key"] == "beacon_clock_not_found"
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.full


@pytest.mark.asyncio
async def test_a_full_search_out_of_time_after_a_finding_keeps_the_finding(
    harness: _Harness,
) -> None:
    start = await harness.not_found()
    await harness.search.async_request_retry(DEVICE, now=start + 60)
    await harness.after_wait(start + 60)
    await harness.finish()
    harness.resolver.report = {"result": RESULT_TIME_BUDGET_EXHAUSTED}
    await harness.search.async_request_retry(DEVICE, now=start + 120)
    await harness.after_wait(start + 120)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]

    assert harness.issues[ISSUE_ID]["translation_key"] == "beacon_clock_not_found"
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.full
    # So it still does not lapse.
    await harness.tick(PAIR_DATE + 365 * DAY)
    assert ISSUE_ID in harness.issues


@pytest.mark.asyncio
async def test_the_finding_names_the_advertisements_it_compared(
    harness: _Harness,
) -> None:
    start = await harness.not_found()
    assert harness.issues[ISSUE_ID]["translation_placeholders"]["targets"] == "0"
    harness.resolver.report = {"result": RESULT_NO_MATCH, "targets": 3}
    await harness.search.async_request_retry(DEVICE, now=start + 60)
    await harness.after_wait(start + 60)
    await harness.finish()
    assert harness.issues[ISSUE_ID]["translation_placeholders"] == {
        "device": "Keys",
        "targets": "3",
        "hours": "2",
    }


def test_the_finding_text_is_worded_with_its_caveat() -> None:
    import json  # noqa: PLC0415
    from pathlib import Path  # noqa: PLC0415

    base = Path(clock_auto_search.__file__).parent
    names = ["strings.json"] + sorted(
        f"translations/{path.name}" for path in (base / "translations").glob("*.json")
    )
    for name in names:
        issues = json.loads((base / name).read_text(encoding="utf-8"))["issues"]
        finding = issues["beacon_clock_not_found"]["fix_flow"]["step"]["confirm"]
        assert "{targets}" in finding["description"], name
        request = issues["beacon_clock_near_scanner"]["fix_flow"]["step"]["confirm"]
        assert "{targets}" not in request["description"], name
    english = json.loads((base / "strings.json").read_text(encoding="utf-8"))
    finding = english["issues"]["beacon_clock_not_found"]["fix_flow"]["step"]
    text = finding["confirm"]["description"]
    assert "another tracker" in text
    assert "pairing it again" not in text


@pytest.mark.asyncio
async def test_a_waiting_full_search_does_not_hold_up_a_short_one(
    harness: _Harness,
) -> None:
    start = await harness.not_found()
    # The full search of DEVICE is older but waits for a near advertisement.
    harness.resolver.near_targets = 0
    await harness.search.async_request_retry(DEVICE, now=start + 60)
    harness.resolver.identities = [
        _identity(),
        _identity(OTHER, pair_date=start + 50),
    ]
    await harness.tick(start + 120)
    await harness.tick(start + 120 + AUTO_SEARCH_GRACE_S)
    await asyncio.sleep(0)
    await harness.finish()
    assert harness.resolver.calls[-1][0][0].registry_id == OTHER


@pytest.mark.asyncio
async def test_the_backoff_stops_growing_at_its_cap(harness: _Harness) -> None:
    harness.resolver.report = {"result": "no_eik"}
    await harness.raised()
    deferrals = harness.search._deferrals
    now = NOW + AUTO_SEARCH_GRACE_S
    waits: list[int] = []
    for _ in range(10):
        await harness.tick(now)
        await harness.finish()
        waits.append(deferrals[DEVICE].not_before - now)
        now = deferrals[DEVICE].not_before
    assert waits[:3] == [60, 120, 240]
    assert waits[-3:] == [3600, 3600, 3600]


@pytest.mark.asyncio
async def test_a_new_provisioning_starts_the_backoff_afresh(
    harness: _Harness,
) -> None:
    harness.resolver.report = {"result": "no_eik"}
    await harness.raised()
    deferrals = harness.search._deferrals
    now = NOW + AUTO_SEARCH_GRACE_S
    for _ in range(4):
        await harness.tick(now)
        await harness.finish()
        now = deferrals[DEVICE].not_before
    assert deferrals[DEVICE].attempts == 4

    harness.resolver.identities = [_identity(pair_date=now - 5)]
    await harness.tick(now)
    await harness.tick(now + AUTO_SEARCH_GRACE_S)
    await harness.finish()
    assert deferrals[DEVICE].attempts == 1


@pytest.mark.asyncio
async def test_a_report_exactly_as_old_as_allowed_places_the_tracker_at_home(
    harness: _Harness,
) -> None:
    harness.everybody_home = False
    harness.at_home(NOW - AUTO_SEARCH_PRESENCE_MAX_AGE_S)
    assert harness.search._present_at_home(_identity(), NOW)
    harness.at_home(NOW - AUTO_SEARCH_PRESENCE_MAX_AGE_S - 1)
    assert not harness.search._present_at_home(_identity(), NOW)


@pytest.mark.asyncio
async def test_a_requested_search_is_not_turned_back_into_a_request(
    harness: _Harness,
) -> None:
    # The request was raised once the tracker came home; the user confirmed,
    # and the full search waits for an advertisement next to a scanner.
    harness.everybody_home = False
    harness.resolver.report = {"result": RESULT_NO_MATCH}
    await harness.raised()
    harness.away(NOW + AUTO_SEARCH_GRACE_S)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await harness.finish()
    harness.at_home(NOW + DAY - 60)
    await harness.tick(NOW + DAY)
    assert ISSUE_ID in harness.issues
    harness.resolver.near_targets = 0
    await harness.search.async_request_retry(DEVICE, now=NOW + DAY + 60)

    harness.at_home(NOW + DAY + 60)
    await harness.tick(NOW + DAY + 120)
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_PENDING, True)


@pytest.mark.asyncio
async def test_the_option_of_the_options_wins_over_the_entry_data(
    harness: _Harness,
) -> None:
    # The setup stored the switch in the entry data; the options flow
    # changed it since.
    entry = harness.hass.config_entries.async_get_entry(ENTRY)
    entry.data[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.raised()

    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    entry.data[OPT_AUTOMATIC_CLOCK_SEARCH] = True
    await harness.tick(NOW + 60)
    assert harness.search.event_for(DEVICE) is None


# --- A tracker shared between accounts ------------------------------------------


@pytest.mark.asyncio
async def test_a_shared_tracker_is_searched_once_under_its_key(
    harness: _Harness,
) -> None:
    # One tracker, one device per account, the same key; listed in any order.
    # Each device has its event; one short search and one issue do for both.
    harness.resolver.identities = [_identity(OTHER, identity_key=EIK), _identity()]
    await harness.raised()
    assert harness.search.event_for(OTHER) is not None

    for later in (0, 60, 120):
        await harness.tick(NOW + AUTO_SEARCH_GRACE_S + later)
        await harness.finish()
    assert [call[0][0].registry_id for call in harness.resolver.calls] == [DEVICE]
    assert set(harness.issues) == {ISSUE_ID}
    other = harness.search.event_for(OTHER)
    assert other is not None
    assert (other.state, other.short_done) == (STATE_PENDING, False)


@pytest.mark.asyncio
async def test_a_shared_tracker_is_searched_by_the_account_that_has_it_on(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [
        _identity(config_entry_id="gone"),
        _identity(OTHER, identity_key=EIK),
    ]
    await harness.search.async_start()
    await harness.tick(NOW)
    assert harness.search.event_for(DEVICE) is None
    assert harness.search.event_for(OTHER) is not None


@pytest.mark.asyncio
async def test_a_new_provisioning_under_a_shared_key_replaces_the_old_event(
    harness: _Harness,
) -> None:
    # OTHER had an event of its own; the tracker is now shared with DEVICE,
    # and both report a new provisioning: the old event goes, each device has
    # one for the new date, and one search runs for the key.
    harness.resolver.identities = [_identity(OTHER, identity_key=EIK)]
    await harness.search.async_start()
    await harness.tick(NOW)
    old = harness.search.event_for(OTHER)
    assert old is not None
    harness.resolver.identities = [
        _identity(pair_date=PAIR_DATE + 60),
        _identity(OTHER, identity_key=EIK, pair_date=PAIR_DATE + 60),
    ]
    await harness.tick(NOW + 60)
    for registry_id in (DEVICE, OTHER):
        event = harness.search.event_for(registry_id)
        assert event is not None and event is not old
        assert event.pair_date == PAIR_DATE + 60
    for later in (0, 60):
        await harness.tick(NOW + 60 + AUTO_SEARCH_GRACE_S + later)
        await harness.finish()
    assert [call[0][0].registry_id for call in harness.resolver.calls] == [DEVICE]


@pytest.mark.asyncio
async def test_trackers_with_their_own_keys_are_searched_each(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [_identity(), _identity(OTHER)]
    await harness.raised()
    assert harness.search.event_for(OTHER) is not None


# --- Review round with Fable (2026-12-14) ---------------------------------------


OTHER_ISSUE_ID: Final = f"beacon_clock_not_found_{OTHER}"


def _shared_across_entries(harness: _Harness) -> None:
    """DEVICE in ENTRY and OTHER in a second entry, one tracker, one key."""
    harness.second_entry()
    harness.resolver.identities = [
        _identity(),
        _identity(OTHER, identity_key=EIK, config_entry_id=OTHER_ENTRY),
    ]


@pytest.mark.asyncio
async def test_a_shared_tracker_is_taken_over_when_its_holder_leaves_the_registry(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [_identity(), _identity(OTHER, identity_key=EIK)]
    failed_at = await harness.not_found()
    assert set(harness.issues) == {ISSUE_ID}

    # The account of DEVICE is removed; the tracker stays with OTHER.
    harness.resolver.identities = [_identity(OTHER, identity_key=EIK)]
    del harness.devices[DEVICE]
    await harness.tick(failed_at + 60)

    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert [call[0][0].registry_id for call in harness.resolver.calls] == [
        DEVICE,
        OTHER,
    ]
    assert set(harness.issues) == {OTHER_ISSUE_ID}


@pytest.mark.asyncio
async def test_a_shared_tracker_is_taken_over_when_its_holder_is_switched_off(
    harness: _Harness,
) -> None:
    _shared_across_entries(harness)
    failed_at = await harness.not_found()

    # The option is switched off for the account of DEVICE only.
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(failed_at + 60)

    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert harness.search.event_for(DEVICE) is None
    assert set(harness.issues) == {OTHER_ISSUE_ID}


@pytest.mark.asyncio
async def test_a_shared_tracker_is_searched_while_its_holder_is_unloaded(
    harness: _Harness,
) -> None:
    _shared_across_entries(harness)
    failed_at = await harness.not_found()

    # The config entry of DEVICE is unloaded: its device stays in the
    # registry with its request, its identities leave the resolver.
    harness.entries[ENTRY].state = ConfigEntryState.NOT_LOADED
    harness.resolver.identities = [
        _identity(OTHER, identity_key=EIK, config_entry_id=OTHER_ENTRY)
    ]
    await harness.tick(failed_at + 60)

    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    # The loaded account asks for the tracker; the request of the unloaded
    # one stands until its entry is back or removed.
    assert set(harness.issues) == {ISSUE_ID, OTHER_ISSUE_ID}


@pytest.mark.asyncio
async def test_each_request_of_a_shared_tracker_can_be_confirmed(
    harness: _Harness,
) -> None:
    # Both accounts ended up with a request (one entry was unloaded at the
    # time); confirming one starts its full search despite the other.
    await test_a_shared_tracker_is_searched_while_its_holder_is_unloaded(harness)
    harness.entries[ENTRY].state = ConfigEntryState.LOADED
    _shared_across_entries(harness)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 120)

    retry = await harness.search.async_request_retry(
        DEVICE, now=NOW + AUTO_SEARCH_GRACE_S + 180
    )
    assert retry == RETRY_REQUESTED
    await harness.after_wait(NOW + AUTO_SEARCH_GRACE_S + 180)
    await harness.finish()
    assert harness.resolver.calls[-1][0][0].registry_id == DEVICE
    assert harness.resolver.calls[-1][1]["min_rssi"] == AUTO_SEARCH_NEAR_MIN_RSSI


@pytest.mark.asyncio
async def test_a_device_that_gets_its_own_key_no_longer_waits(
    harness: _Harness,
) -> None:
    # OTHER was listed under DEVICE's key, then with a key of its own: the
    # request of DEVICE no longer holds it back.
    harness.resolver.identities = [_identity(), _identity(OTHER, identity_key=EIK)]
    failed_at = await harness.not_found()
    harness.resolver.identities = [_identity(), _identity(OTHER)]
    await harness.tick(failed_at + 60)

    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert set(harness.issues) == {ISSUE_ID, OTHER_ISSUE_ID}


@pytest.mark.asyncio
async def test_the_fix_flow_names_the_device_as_it_is_called_now(
    harness: _Harness,
) -> None:
    await harness.not_found()
    harness.devices[DEVICE].name_by_user = "Bag"

    form = await harness.flow().async_step_init()

    assert form["description_placeholders"]["device"] == "Bag"
    assert harness.issues[ISSUE_ID]["translation_placeholders"]["device"] == "Keys"


@pytest.mark.asyncio
async def test_a_device_without_a_usable_key_is_held_by_no_other(
    harness: _Harness,
) -> None:
    # Nothing to compare: its own request is raised as for any device.
    harness.resolver.identities = [_identity(identity_key=b"")]
    await harness.not_found()
    assert set(harness.issues) == {ISSUE_ID}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("device_id", "expected"),
    [
        pytest.param(None, {"device": ""}, id="no device id"),
        pytest.param(DEVICE, {"device": "Keys"}, id="no issue"),
    ],
)
async def test_the_fix_flow_form_without_an_issue_names_the_device_only(
    harness: _Harness, device_id: str | None, expected: dict[str, str]
) -> None:
    form = await harness.flow(device_id).async_step_init()
    assert form["description_placeholders"] == expected


@pytest.mark.asyncio
async def test_a_holder_missing_from_one_refresh_still_holds_its_key(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [_identity(), _identity(OTHER, identity_key=EIK)]
    await harness.raised()

    # DEVICE is absent from one refresh while OTHER reports a new pairing.
    harness.resolver.identities = [
        _identity(OTHER, identity_key=EIK, pair_date=PAIR_DATE + 60)
    ]
    await harness.tick(NOW + 120)
    harness.resolver.identities = [
        _identity(),
        _identity(OTHER, identity_key=EIK, pair_date=PAIR_DATE + 60),
    ]
    for later in (0, 60, 120, 180):
        await harness.tick(NOW + AUTO_SEARCH_GRACE_S + later)
        await harness.finish()

    assert [call[0][0].registry_id for call in harness.resolver.calls] == [DEVICE]
    assert set(harness.issues) == {ISSUE_ID}


@pytest.mark.asyncio
async def test_a_device_under_a_held_key_waits_with_its_request(
    harness: _Harness,
) -> None:
    # OTHER searched while DEVICE was absent; DEVICE came back and holds a
    # request: OTHER's failed short search raises none of its own.
    harness.resolver.identities = [_identity(), _identity(OTHER, identity_key=EIK)]
    await harness.search.async_start()
    await harness.tick(NOW)
    harness.resolver.gate = asyncio.Event()
    harness.resolver.identities = [_identity(OTHER, identity_key=EIK)]
    harness.search._records[DEVICE].event = None
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await asyncio.sleep(0)
    assert [call[0][0].registry_id for call in harness.resolver.calls] == [OTHER]
    # Meanwhile DEVICE has a request.
    harness.search._records[DEVICE].event = clock_auto_search.SearchEvent(
        trigger=TRIGGER_PAIR_DATE,
        created=NOW,
        state=STATE_NOT_FOUND,
        pair_date=PAIR_DATE,
    )
    harness.resolver.gate.set()
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]

    other = harness.search.event_for(OTHER)
    assert other is not None
    assert (other.state, other.short_done) == (STATE_PENDING, True)
    assert OTHER_ISSUE_ID not in harness.issues
    # And it does not raise one when it is reported at home later.
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    assert OTHER_ISSUE_ID not in harness.issues


@pytest.mark.asyncio
async def test_the_full_search_of_an_unloaded_entry_goes_back_to_the_request(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    harness.resolver.gate = asyncio.Event()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    await harness.after_wait(failed_at + 60)
    await asyncio.sleep(0)
    assert harness.search.search_task is not None

    # A moment's gap in the refresh does not end it.
    harness.resolver.identities = []
    await harness.tick(failed_at + 120)
    assert harness.search.search_task is not None

    # The entry is unloaded: it ends, and the request stands as it was.
    harness.entries[ENTRY].state = ConfigEntryState.NOT_LOADED
    await harness.tick(failed_at + 180)
    assert await harness.finish() == [CANCELLED]
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    assert set(harness.issues) == {ISSUE_ID}
    assert _Store.payload["devices"][DEVICE]["event"]["state"] == STATE_NOT_FOUND


@pytest.mark.asyncio
async def test_the_short_search_of_an_unloaded_entry_stays_pending(
    harness: _Harness,
) -> None:
    await harness.raised()
    await harness.searching(NOW + AUTO_SEARCH_GRACE_S)
    harness.entries[ENTRY].state = ConfigEntryState.NOT_LOADED
    harness.resolver.identities = []
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)

    assert await harness.finish() == [CANCELLED]
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.short_done) == (STATE_PENDING, False)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("full", "state"),
    [
        (False, ConfigEntryState.UNLOAD_IN_PROGRESS),
        (True, ConfigEntryState.SETUP_RETRY),
    ],
    ids=["short-unloading", "full-setup-retry"],
)
async def test_no_search_starts_while_the_entry_is_not_loaded(
    harness: _Harness, full: bool, state: ConfigEntryState
) -> None:
    # Another account keeps the instance alive, and the resolver still lists
    # the device: until the refresh after an unload, and while a failed setup
    # is retried.
    harness.second_entry()
    if full:
        due = await _requested(harness) + AUTO_SEARCH_FULL_WAIT_S
    else:
        await harness.raised()
        due = NOW + AUTO_SEARCH_GRACE_S
    searches = len(harness.resolver.calls)
    harness.entries[ENTRY].state = state
    await harness.tick(due)

    assert await harness.finish() == []
    assert len(harness.resolver.calls) == searches
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_PENDING, full)

    # It waits for the entry and starts once that is loaded again.
    harness.entries[ENTRY].state = ConfigEntryState.LOADED
    await harness.tick(due + 60)
    assert len(await harness.finish()) == 1
    assert len(harness.resolver.calls) == searches + 1


@pytest.mark.asyncio
async def test_the_event_of_an_unloaded_entry_holds_up_no_other(
    harness: _Harness,
) -> None:
    harness.second_entry()
    harness.resolver.identities = [
        _identity(),
        _identity(OTHER, config_entry_id=OTHER_ENTRY),
    ]
    await harness.raised()
    # Of two events of one second, DEVICE's comes first.
    assert DEVICE < OTHER
    harness.entries[ENTRY].state = ConfigEntryState.NOT_LOADED
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)

    assert len(await harness.finish()) == 1
    assert [call[0][0].registry_id for call in harness.resolver.calls] == [OTHER]


@pytest.mark.asyncio
async def test_a_raised_request_is_not_raised_again(
    harness: _Harness, caplog: pytest.LogCaptureFixture
) -> None:
    # Away at the short search, at home later: the request is raised once.
    harness.away(NOW + AUTO_SEARCH_GRACE_S)
    await harness.raised()
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    harness.at_home(NOW + AUTO_SEARCH_GRACE_S + 60)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    issue = harness.issues[ISSUE_ID]
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.short_done) == (STATE_NOT_FOUND, True)

    caplog.set_level(logging.INFO, logger=MODULE_LOGGER)
    caplog.clear()
    harness.at_home(NOW + AUTO_SEARCH_GRACE_S + 120)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 120)
    assert harness.issues[ISSUE_ID] is issue
    assert caplog.records == []


@pytest.mark.asyncio
async def test_a_ready_event_of_a_device_missing_from_the_refresh_waits(
    harness: _Harness,
) -> None:
    await harness.raised()
    harness.resolver.identities = []
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)

    assert harness.search.search_task is None
    assert harness.resolver.calls == []
    assert harness.search.event_for(DEVICE) is not None


@pytest.mark.asyncio
async def test_presence_is_judged_by_the_age_of_the_position(
    harness: _Harness,
) -> None:
    # A place-only update renewed the row; the coordinates are two hours old.
    started = NOW + AUTO_SEARCH_GRACE_S
    harness.at_home(started - 60, **{POSITION_SEEN_KEY: started - 2 * 3600})
    await harness.raised()
    await harness.tick(started)

    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    assert harness.issues == {}


def test_devices_are_compared_by_prints_that_reveal_no_key() -> None:
    import hashlib  # noqa: PLC0415

    prints = clock_auto_search._key_prints(
        [_identity(), _identity(identity_key=EIK.hex())]
    )
    assert len(prints) == 1
    (only,) = prints
    assert EIK not in only
    assert only != hashlib.sha256(EIK).digest()
    for unusable in (b"", "not hex", None):
        identities = [_identity(identity_key=unusable)]
        assert clock_auto_search._key_prints(identities) == frozenset()
    # The series count reads the same keys: hex text is one key, not a crash.
    assert clock_auto_search.key_series(
        [_identity(), _identity(identity_key=EIK.hex())]
    ) == clock_auto_search.key_series([_identity()])


# --- Review round with Opus (2026-12-14) ----------------------------------------


@pytest.mark.asyncio
async def test_a_confirmed_request_still_holds_its_key(harness: _Harness) -> None:
    # The other device must not search and ask for itself while the
    # requested full search of the key waits or runs.
    harness.resolver.identities = [_identity(), _identity(OTHER, identity_key=EIK)]
    failed_at = await harness.not_found()

    retry = await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    assert retry == RETRY_REQUESTED
    await harness.finish()
    for later in (
        120,
        180,
        60 + AUTO_SEARCH_FULL_WAIT_S,
        120 + AUTO_SEARCH_FULL_WAIT_S,
    ):
        await harness.tick(failed_at + later)
        await harness.finish()

    assert set(harness.issues) == {ISSUE_ID}
    assert [call[0][0].registry_id for call in harness.resolver.calls] == [
        DEVICE,
        DEVICE,
    ]


@pytest.mark.asyncio
async def test_of_two_waiting_devices_the_first_at_home_raises_the_request(
    harness: _Harness,
) -> None:
    # Both searched away from home: DEVICE first, OTHER while DEVICE's
    # entry was not loaded. Neither waits for the other.
    _shared_across_entries(harness)
    started = NOW + AUTO_SEARCH_GRACE_S
    harness.away(started, DEVICE)
    harness.away(started, OTHER)
    await harness.raised()
    await harness.tick(started)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    harness.entries[ENTRY].state = ConfigEntryState.NOT_LOADED
    harness.resolver.identities = [
        _identity(OTHER, identity_key=EIK, config_entry_id=OTHER_ENTRY)
    ]
    await harness.tick(started + 60)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    harness.entries[ENTRY].state = ConfigEntryState.LOADED
    _shared_across_entries(harness)

    # Only OTHER's account reports it at home: OTHER asks, DEVICE waits.
    later = started + 3600
    harness.at_home(later - 60, OTHER)
    await harness.tick(later)
    assert set(harness.issues) == {OTHER_ISSUE_ID}

    # Now DEVICE's account reports it at home as well: still one request.
    harness.at_home(later, DEVICE)
    await harness.tick(later + 60)
    assert set(harness.issues) == {OTHER_ISSUE_ID}
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.state == STATE_PENDING


@pytest.mark.asyncio
async def test_switching_the_option_off_and_on_again_raises_the_event_again(
    harness: _Harness,
) -> None:
    await harness.raised()
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(NOW + 60)
    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["pair_date"] is None

    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = True
    await harness.tick(NOW + 120)
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date == PAIR_DATE


@pytest.mark.asyncio
async def test_a_requested_full_search_goes_back_to_the_request_on_reload(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    harness.resolver.gate = asyncio.Event()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    await harness.after_wait(failed_at + 60)
    await asyncio.sleep(0)
    assert harness.search.search_task is not None
    calls = len(harness.resolver.calls)
    assert _Store.payload["devices"][DEVICE]["event"]["retry"] is True

    # The last entry is reloaded: the instance stops, a new one loads.
    harness.search.stop()
    assert await harness.finish() == [CANCELLED]
    harness.resolver.gate = None
    harness.search = BeaconClockAutoSearch(harness.hass, harness.resolver)
    await harness.search.async_start()
    await harness.tick(failed_at + 120)
    await harness.finish()

    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    assert len(harness.resolver.calls) == calls
    assert set(harness.issues) == {ISSUE_ID}


@pytest.mark.asyncio
async def test_unloading_the_entry_of_the_search_ends_it_at_once(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    harness.resolver.gate = asyncio.Event()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    await harness.after_wait(failed_at + 60)
    await asyncio.sleep(0)
    task = harness.search.search_task
    assert task is not None

    # Another entry is unloaded: nothing happens to this search.
    harness.search.entry_unloaded(OTHER_ENTRY)
    await asyncio.sleep(0)
    assert harness.search.search_task is task

    # Its own entry is unloaded and loaded again before the next look.
    harness.search.entry_unloaded(ENTRY)
    assert await harness.finish() == [CANCELLED]
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    harness.resolver.gate = None
    await harness.tick(failed_at + 120)
    await harness.finish()
    assert harness.search.event_for(DEVICE) is event
    assert event.state == STATE_NOT_FOUND


def test_unloading_an_entry_without_a_search_changes_nothing(
    harness: _Harness,
) -> None:
    harness.search.entry_unloaded(ENTRY)
    assert harness.search.search_task is None


@pytest.mark.asyncio
async def test_a_device_leaving_the_registry_is_forgotten_entirely(
    harness: _Harness,
) -> None:
    await harness.raised()
    assert DEVICE in harness.search._key_prints
    harness.resolver.identities = []
    del harness.devices[DEVICE]
    await harness.tick(NOW + 60)

    assert DEVICE not in harness.search._key_prints
    assert DEVICE not in harness.search._entry_of
    assert harness.search.event_for(DEVICE) is None


@pytest.mark.asyncio
async def test_a_device_whose_key_was_searched_does_not_search_again(
    harness: _Harness,
) -> None:
    # DEVICE searched away from home and waits for presence: OTHER, under
    # the same key, does not run a second short search meanwhile.
    harness.resolver.identities = [_identity(), _identity(OTHER, identity_key=EIK)]
    started = NOW + AUTO_SEARCH_GRACE_S
    harness.away(started, DEVICE)
    harness.away(started, OTHER)
    await harness.raised()
    for later in (0, 60, 120):
        await harness.tick(started + later)
        await harness.finish()

    assert [call[0][0].registry_id for call in harness.resolver.calls] == [DEVICE]
    assert harness.issues == {}


@pytest.mark.asyncio
async def test_a_match_keeps_the_pairing_date_remembered(harness: _Harness) -> None:
    # Only switching the option off forgets the date: a settled event does
    # not come back.
    await harness.raised()
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=PAIR_DATE)
    await harness.tick(NOW + 60)
    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["pair_date"] == PAIR_DATE
    await harness.tick(NOW + 120)
    assert harness.search.event_for(DEVICE) is None


# --- Review round of the maintainer (2026-12-19) -------------------------------

# C4: an anchor date that stands in for a missing pairing date
# (``DeviceIdentity.pair_date_is_fallback``) is no provisioning.


@pytest.mark.asyncio
async def test_a_fallback_date_raises_no_event_and_keeps_the_remembered_one(
    harness: _Harness,
) -> None:
    _Store.payload = {"devices": {DEVICE: {"pair_date": NOW - 400 * DAY}}}
    harness.resolver.identities = [
        _identity(pair_date=NOW - 5 * DAY, pair_date_is_fallback=True)
    ]
    await harness.search.async_start()
    await harness.tick(NOW)

    assert harness.search.event_for(DEVICE) is None
    assert _Store.saves == 0
    assert _Store.payload["devices"][DEVICE]["pair_date"] == NOW - 400 * DAY


@pytest.mark.asyncio
async def test_a_first_fallback_date_is_not_remembered(harness: _Harness) -> None:
    harness.resolver.identities = [
        _identity(pair_date=NOW - 5 * DAY, pair_date_is_fallback=True)
    ]
    await harness.search.async_start()
    await harness.tick(NOW)

    assert DEVICE not in harness.search._records
    assert _Store.saves == 0


@pytest.mark.asyncio
async def test_a_fallback_date_leaves_an_open_event_alone(harness: _Harness) -> None:
    await harness.raised()
    event = harness.search.event_for(DEVICE)
    harness.resolver.identities = [
        _identity(pair_date=PAIR_DATE + DAY, pair_date_is_fallback=True)
    ]
    await harness.tick(NOW + 60)

    assert harness.search.event_for(DEVICE) is event
    assert _Store.payload["devices"][DEVICE]["pair_date"] == PAIR_DATE


@pytest.mark.asyncio
async def test_the_reported_date_after_a_fallback_raises_its_event(
    harness: _Harness,
) -> None:
    harness.resolver.identities = [
        _identity(pair_date=NOW - DAY, pair_date_is_fallback=True)
    ]
    await harness.search.async_start()
    await harness.tick(NOW)
    # The pairing date arrives, earlier than the fallback was.
    harness.resolver.identities = [_identity(pair_date=PAIR_DATE)]
    await harness.tick(NOW + 60)

    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date == PAIR_DATE
    assert _Store.payload["devices"][DEVICE]["pair_date"] == PAIR_DATE


# C5: switching the option off forgets the pairing date in every case, so
# that switching it on again counts a recent pairing as new (``docs/FMDN.md``).


async def _settled(harness: _Harness) -> None:
    """Raise the event and let the regular lookup settle it; the date stays."""
    await harness.raised()
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=PAIR_DATE)
    await harness.tick(NOW + 60)
    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["pair_date"] == PAIR_DATE
    harness.resolver.sightings.clear()


@pytest.mark.asyncio
async def test_switching_off_after_a_settled_event_forgets_the_date(
    harness: _Harness,
) -> None:
    await _settled(harness)
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(NOW + 120)
    assert _Store.payload["devices"][DEVICE]["pair_date"] is None

    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = True
    await harness.tick(NOW + 180)
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date == PAIR_DATE


@pytest.mark.asyncio
async def test_switching_off_through_the_fix_flow_forgets_the_date(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    done = await harness.flow().async_step_confirm({})
    assert done["type"] == "abort" and done["reason"] == "automatic_search_off"
    assert _Store.payload["devices"][DEVICE] == {"pair_date": None, "event": None}

    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = True
    await harness.tick(failed_at + 60)
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.pair_date == PAIR_DATE


@pytest.mark.asyncio
async def test_switched_off_and_matched_in_one_look_forgets_the_date(
    harness: _Harness,
) -> None:
    await harness.raised()
    harness.resolver.sightings[DEVICE] = SimpleNamespace(observed_at=PAIR_DATE)
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(NOW + 60)
    assert harness.search.event_for(DEVICE) is None
    assert _Store.payload["devices"][DEVICE]["pair_date"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [{"pair_date": None}, {"pair_date": NOW, "pair_date_is_fallback": True}],
    ids=["no date", "fallback date"],
)
async def test_switching_off_forgets_the_date_whatever_the_refresh_reports(
    harness: _Harness, overrides: dict[str, Any]
) -> None:
    await _settled(harness)
    harness.resolver.identities = [_identity(**overrides)]
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(NOW + 120)
    assert _Store.payload["devices"][DEVICE]["pair_date"] is None


@pytest.mark.asyncio
async def test_forgetting_writes_only_when_a_date_was_remembered(
    harness: _Harness,
) -> None:
    await _settled(harness)
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    saves = _Store.saves
    await harness.tick(NOW + 120)
    assert _Store.saves == saves + 1
    await harness.tick(NOW + 180)
    assert _Store.saves == saves + 1


@pytest.mark.asyncio
async def test_switching_off_one_entry_keeps_the_dates_of_another(
    harness: _Harness,
) -> None:
    harness.second_entry()
    harness.resolver.identities = [
        _identity(),
        _identity(OTHER, config_entry_id=OTHER_ENTRY),
    ]
    await harness.raised()
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    await harness.tick(NOW + 60)

    assert _Store.payload["devices"][DEVICE]["pair_date"] is None
    assert _Store.payload["devices"][OTHER]["pair_date"] == PAIR_DATE
    assert harness.search.event_for(OTHER) is not None


# C3: the full search compares only what was heard since the confirmation, and
# starts no earlier than one rotation and its jitter after it
# (``AUTO_SEARCH_FULL_WAIT_S``).

# Arbitrary 20 bytes standing for an EID that matched no device.
HEARD_EID: Final = bytes(range(100, 120))


def _real_buffer(harness: _Harness) -> HeardEidBuffer:
    """Let the resolver double count the targets from a real buffer."""
    buffer = HeardEidBuffer()
    harness.resolver.buffer = buffer
    return buffer


@pytest.mark.asyncio
async def test_a_near_sighting_from_before_the_confirmation_starts_nothing(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    buffer = _real_buffer(harness)
    buffer.note(HEARD_EID, float(failed_at + 30), rssi=-50)
    requested = failed_at + 60
    await harness.search.async_request_retry(DEVICE, now=requested)
    await harness.after_wait(requested)
    await harness.finish()
    assert len(harness.resolver.calls) == 1

    # Heard again since the confirmation: now it counts.
    later = requested + AUTO_SEARCH_FULL_WAIT_S + 30
    buffer.note(HEARD_EID, float(later), rssi=-50)
    await harness.tick(later + 30)
    await harness.finish()
    assert len(harness.resolver.calls) == 2
    assert harness.resolver.calls[-1][1]["heard_since"] == requested


@pytest.mark.asyncio
async def test_the_full_search_waits_a_rotation_and_its_jitter_after_confirming(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    buffer = _real_buffer(harness)
    requested = failed_at + 60
    await harness.search.async_request_retry(DEVICE, now=requested)
    # Heard in the second of the confirmation: that counts.
    buffer.note(HEARD_EID, float(requested), rssi=-50)

    await harness.tick(requested + AUTO_SEARCH_FULL_WAIT_S - 1)
    await harness.finish()
    assert len(harness.resolver.calls) == 1
    await harness.tick(requested + AUTO_SEARCH_FULL_WAIT_S)
    await harness.finish()
    assert len(harness.resolver.calls) == 2
    # One rotation period and the jitter of up to 204 s (docs/FMDN.md S3.2).
    assert AUTO_SEARCH_FULL_WAIT_S == 1024 + 204


@pytest.mark.asyncio
async def test_a_weak_sighting_since_the_confirmation_starts_nothing(
    harness: _Harness,
) -> None:
    failed_at = await harness.not_found()
    buffer = _real_buffer(harness)
    requested = failed_at + 60
    await harness.search.async_request_retry(DEVICE, now=requested)
    buffer.note(HEARD_EID, float(requested + 60), rssi=AUTO_SEARCH_NEAR_MIN_RSSI - 1)
    await harness.after_wait(requested)
    await harness.finish()
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_the_short_search_counts_without_a_time_filter(
    harness: _Harness,
) -> None:
    await harness.not_found()
    assert harness.resolver.target_since == [None]
    assert harness.resolver.calls[0][1]["heard_since"] is None


# C1: a requested full search can be stopped where it was requested.


async def _requested(harness: _Harness) -> int:
    """Let the short search fail, request the full one; return the request time."""
    failed_at = await harness.not_found()
    requested = failed_at + 60
    retry = await harness.search.async_request_retry(DEVICE, now=requested)
    assert retry == RETRY_REQUESTED
    return requested


@pytest.mark.asyncio
async def test_a_request_turns_the_issue_into_a_notice_that_it_can_be_stopped(
    harness: _Harness,
) -> None:
    await _requested(harness)
    issue = harness.issues[ISSUE_ID]
    assert issue["translation_key"] == SEARCHING_KEY
    assert set(issue["translation_placeholders"]) == {"device", "targets", "hours"}

    form = await harness.flow().async_step_init()
    assert form["type"] == "form" and form["step_id"] == "stop"
    assert form["description_placeholders"]["device"] == "Keys"


@pytest.mark.asyncio
async def test_stopping_a_running_search_cancels_it_for_good(
    harness: _Harness,
) -> None:
    failed_at, _task = await _requested_full_search(harness)
    done = await harness.flow().async_step_stop({})
    assert done["type"] == "abort" and done["reason"] == "search_stopped"
    assert await harness.finish() == [CANCELLED]

    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    assert harness.issues[ISSUE_ID]["translation_key"] == NEAR_KEY
    assert _Store.payload["devices"][DEVICE]["event"]["retry"] is False
    # No search starts again, also not after the backoff of a deferral.
    harness.resolver.gate = None
    calls = len(harness.resolver.calls)
    started = failed_at + 60 + AUTO_SEARCH_FULL_WAIT_S
    for later in (60, 120, 3600, 2 * 3600):
        await harness.tick(started + later)
        await harness.finish()
    assert len(harness.resolver.calls) == calls


@pytest.mark.asyncio
async def test_the_action_stops_a_running_full_search_for_good(
    harness: _Harness,
) -> None:
    """The action ends what the repair dialog ends, without naming a device."""
    failed_at, _task = await _requested_full_search(harness)
    stopped = await harness.search.async_stop_full_search()
    assert stopped == clock_auto_search.CANCEL_STOPPED
    # The task may still be ending; a second call has nothing more to stop.
    again = await harness.search.async_stop_full_search()
    assert again == clock_auto_search.CANCEL_NOTHING_RUNNING
    assert await harness.finish() == [CANCELLED]

    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    assert harness.issues[ISSUE_ID]["translation_key"] == NEAR_KEY
    harness.resolver.gate = None
    calls = len(harness.resolver.calls)
    started = failed_at + 60 + AUTO_SEARCH_FULL_WAIT_S
    for later in (60, 120, 3600, 2 * 3600):
        await harness.tick(started + later)
        await harness.finish()
    assert len(harness.resolver.calls) == calls


@pytest.mark.asyncio
async def test_the_action_lets_a_short_search_run_out(harness: _Harness) -> None:
    await harness.raised()
    await harness.searching(NOW + AUTO_SEARCH_GRACE_S)
    stopped = await harness.search.async_stop_full_search()
    assert stopped == clock_auto_search.CANCEL_SHORT_SEARCH_RUNNING
    assert harness.resolver.gate is not None
    harness.resolver.gate.set()
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]


@pytest.mark.asyncio
async def test_the_action_stops_the_search_of_an_event_that_ended_meanwhile(
    harness: _Harness,
) -> None:
    """The option went off before a look noticed: event and search go."""
    await _requested_full_search(harness)
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    stopped = await harness.search.async_stop_full_search()
    assert stopped == clock_auto_search.CANCEL_STOPPED
    assert harness.search.event_for(DEVICE) is None
    # The task is still ending, for an event that is gone.
    assert harness.search.search_task is not None
    again = await harness.search.async_stop_full_search()
    assert again == clock_auto_search.CANCEL_NOTHING_RUNNING
    assert await harness.finish() == [CANCELLED]


@pytest.mark.asyncio
async def test_after_the_stop_the_waiting_search_of_another_tracker_starts(
    harness: _Harness,
) -> None:
    """The user requested that one as well; only the running search is stopped."""
    harness.resolver.identities = [_identity(DEVICE), _identity(OTHER)]
    await harness.search.async_start()
    await harness.tick(NOW)
    for look in (0, 60):
        await harness.tick(NOW + AUTO_SEARCH_GRACE_S + look)
        assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]
    requested = NOW + AUTO_SEARCH_GRACE_S + 120
    for device in (DEVICE, OTHER):
        retry = await harness.search.async_request_retry(device, now=requested)
        assert retry == RETRY_REQUESTED
    first = await harness.searching(requested + AUTO_SEARCH_FULL_WAIT_S)
    running = harness.resolver.calls[-1][0][0].registry_id

    stopped = await harness.search.async_stop_full_search()
    assert stopped == clock_auto_search.CANCEL_STOPPED
    assert await harness.finish() == [CANCELLED]
    second = await harness.searching(requested + AUTO_SEARCH_FULL_WAIT_S + 60)
    assert second is not first
    assert {running, harness.resolver.calls[-1][0][0].registry_id} == {DEVICE, OTHER}
    harness.search.stop()
    assert await harness.finish() == [CANCELLED]


@pytest.mark.asyncio
@pytest.mark.parametrize("at_home", [True, False])
async def test_the_action_finds_nothing_while_a_result_is_written(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, at_home: bool
) -> None:
    """The short search has ended; only its task still saves the event."""
    harness.everybody_home = at_home
    await harness.raised()
    saving = asyncio.Event()
    release = asyncio.Event()

    async def _slow_save(_store: Any, _payload: Any) -> None:
        saving.set()
        await release.wait()

    monkeypatch.setattr(_Store, "async_save", _slow_save)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S)
    await asyncio.wait_for(saving.wait(), timeout=5)
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.short_done is not at_home
    assert harness.search.search_task is not None
    stopped = await harness.search.async_stop_full_search()
    assert stopped == clock_auto_search.CANCEL_NOTHING_RUNNING
    release.set()
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]


@pytest.mark.asyncio
async def test_the_action_leaves_a_waiting_full_search_to_its_repair(
    harness: _Harness,
) -> None:
    """Nothing loads the CPU yet; the repair issue of the device stops it."""
    requested = await _requested(harness)
    stopped = await harness.search.async_stop_full_search()
    assert stopped == clock_auto_search.CANCEL_NOTHING_RUNNING
    await harness.after_wait(requested)
    await harness.finish()
    assert len(harness.resolver.calls) == 2


@pytest.mark.asyncio
async def test_the_action_finds_nothing_before_the_start_and_after_the_stop(
    harness: _Harness,
) -> None:
    nothing = clock_auto_search.CANCEL_NOTHING_RUNNING
    assert await harness.search.async_stop_full_search() == nothing
    await _requested_full_search(harness)
    harness.search.stop()
    assert await harness.search.async_stop_full_search() == nothing
    assert await harness.finish() == [CANCELLED]


@pytest.mark.asyncio
async def test_every_automatic_search_says_that_it_is_one(harness: _Harness) -> None:
    """The resolver tells it from a search of the action by that."""
    requested = await _requested(harness)
    await harness.after_wait(requested)
    await harness.finish()
    assert [options["automatic"] for _, options in harness.resolver.calls] == [
        True,
        True,
    ]


@pytest.mark.asyncio
async def test_stopping_a_waiting_search_starts_nothing(harness: _Harness) -> None:
    requested = await _requested(harness)
    assert harness.search.search_task is None

    stopped = await harness.search.async_cancel_request(DEVICE)
    assert stopped == clock_auto_search.CANCEL_STOPPED
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    assert harness.issues[ISSUE_ID]["translation_key"] == NEAR_KEY
    await harness.after_wait(requested)
    await harness.finish()
    assert len(harness.resolver.calls) == 1


@pytest.mark.asyncio
async def test_a_stop_after_the_search_ended_says_so(harness: _Harness) -> None:
    failed_at = await harness.not_found()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    flow = harness.flow()
    form = await flow.async_step_init()
    assert form["step_id"] == "stop"
    # The full search ends with a finding while the dialog is open.
    await harness.after_wait(failed_at + 60)
    assert await harness.finish() == [clock_auto_search.OUTCOME_NOT_FOUND]

    done = await flow.async_step_stop({})
    assert done["type"] == "abort" and done["reason"] == "search_not_running"
    assert harness.issues[ISSUE_ID]["translation_key"] == FOUND_KEY


@pytest.mark.asyncio
async def test_a_stop_with_nothing_left_to_repair_dismisses_the_issue(
    harness: _Harness,
) -> None:
    await harness.search.async_start()
    done = await harness.flow().async_step_stop({})
    assert done["type"] == "create_entry"
    done = await harness.flow(None).async_step_stop({})
    assert done["type"] == "create_entry"


@pytest.mark.asyncio
async def test_a_new_confirmation_after_a_stop_starts_a_search(
    harness: _Harness,
) -> None:
    requested = await _requested(harness)
    await harness.search.async_cancel_request(DEVICE)
    form = await harness.flow().async_step_init()
    assert form["step_id"] == "confirm"

    again = requested + 300
    assert await harness.search.async_request_retry(DEVICE, now=again) == (
        RETRY_REQUESTED
    )
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.created == again
    await harness.tick(again + AUTO_SEARCH_FULL_WAIT_S - 1)
    await harness.finish()
    assert len(harness.resolver.calls) == 1
    await harness.after_wait(again)
    await harness.finish()
    assert len(harness.resolver.calls) == 2


@pytest.mark.asyncio
async def test_a_stop_changes_nothing_without_a_requested_search(
    harness: _Harness,
) -> None:
    await harness.raised()
    event = harness.search.event_for(DEVICE)
    saves = _Store.saves
    stopped = await harness.search.async_cancel_request(DEVICE)
    assert stopped == clock_auto_search.CANCEL_NOTHING_RUNNING
    assert harness.search.event_for(DEVICE) is event
    assert event is not None and event.state == STATE_PENDING
    assert _Store.saves == saves
    assert harness.issues == {}
    assert await harness.search.async_cancel_request(OTHER) == (
        clock_auto_search.RETRY_NOTHING_TO_REPAIR
    )


@pytest.mark.asyncio
async def test_a_stop_needs_the_integration_loaded(harness: _Harness) -> None:
    # Not started yet: nothing is known.
    assert await harness.search.async_cancel_request(DEVICE) == RETRY_NOT_LOADED
    # Started, then stopped: the issue says what it said before the request.
    await _requested(harness)
    harness.search.stop()
    assert harness.issues[ISSUE_ID]["translation_key"] == NEAR_KEY
    assert await harness.search.async_cancel_request(DEVICE) == RETRY_NOT_LOADED
    done = await harness.flow().async_step_stop({})
    assert done["type"] == "abort" and done["reason"] == "integration_not_loaded"
    # Without the instance: the confirmation step, which says so on submit.
    del harness.hass.data[DOMAIN][DATA_CLOCK_AUTO_SEARCH]
    form = await harness.flow().async_step_init()
    assert form["step_id"] == "confirm"
    done = await harness.flow().async_step_stop({})
    assert done["type"] == "abort" and done["reason"] == "integration_not_loaded"


@pytest.mark.asyncio
async def test_a_stop_while_switched_off_drops_the_event_and_forgets_the_date(
    harness: _Harness,
) -> None:
    await _requested(harness)
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False
    done = await harness.flow().async_step_stop({})
    assert done["type"] == "abort" and done["reason"] == "automatic_search_off"
    assert harness.issues == {}
    assert _Store.payload["devices"][DEVICE] == {"pair_date": None, "event": None}


@pytest.mark.asyncio
async def test_a_stop_after_a_finding_keeps_the_finding(harness: _Harness) -> None:
    start = await harness.not_found()
    harness.resolver.report = {"result": RESULT_NO_MATCH, "targets": 3}
    await harness.search.async_request_retry(DEVICE, now=start + 60)
    await harness.after_wait(start + 60)
    await harness.finish()
    await harness.search.async_request_retry(DEVICE, now=start + 7200)
    assert harness.issues[ISSUE_ID]["translation_key"] == SEARCHING_KEY

    await harness.search.async_cancel_request(DEVICE)
    issue = harness.issues[ISSUE_ID]
    assert issue["translation_key"] == FOUND_KEY
    assert issue["translation_placeholders"]["targets"] == "3"
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.full


@pytest.mark.asyncio
async def test_a_stop_clears_the_backoff(harness: _Harness) -> None:
    requested = await _requested(harness)
    event = harness.search.event_for(DEVICE)
    assert event is not None
    harness.search._deferrals[DEVICE] = clock_auto_search._Deferral(
        event=event, attempts=5, not_before=requested + 3600
    )
    await harness.search.async_cancel_request(DEVICE)
    assert DEVICE not in harness.search._deferrals


@pytest.mark.asyncio
async def test_a_request_is_not_held_up_by_an_old_backoff(harness: _Harness) -> None:
    failed_at = await harness.not_found()
    event = harness.search.event_for(DEVICE)
    assert event is not None
    harness.search._deferrals[DEVICE] = clock_auto_search._Deferral(
        event=event, attempts=7, not_before=failed_at + 3 * 3600
    )
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    await harness.after_wait(failed_at + 60)
    await harness.finish()
    assert len(harness.resolver.calls) == 2


@pytest.mark.asyncio
async def test_a_stale_confirmation_while_the_search_waits_changes_nothing(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    requested = await _requested(harness)
    monkeypatch.setattr(clock_auto_search.time, "time", lambda: float(requested + 60))
    event = harness.search.event_for(DEVICE)
    done = await harness.flow().async_step_confirm({})
    assert done["type"] == "abort" and done["reason"] == "search_requested"
    assert event is not None and (event.created, event.retry) == (requested, True)
    assert harness.issues[ISSUE_ID]["translation_key"] == SEARCHING_KEY


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ["lapsed", "restart", "unloaded", "stop"])
async def test_the_issue_says_again_what_it_said_when_a_request_ends(
    harness: _Harness, way: str
) -> None:
    harness.resolver.near_targets = 0
    requested = await _requested(harness)
    assert harness.issues[ISSUE_ID]["translation_key"] == SEARCHING_KEY
    if way == "lapsed":
        await harness.tick(requested + AUTO_SEARCH_WAIT_LIMIT_S + 1)
    elif way == "restart":
        harness.search = BeaconClockAutoSearch(harness.hass, harness.resolver)
        await harness.search.async_start()
    elif way == "unloaded":
        harness.resolver.near_targets = None
        harness.resolver.gate = asyncio.Event()
        await harness.after_wait(requested)
        await asyncio.sleep(0)
        assert harness.search.search_task is not None
        harness.entries[ENTRY].state = ConfigEntryState.NOT_LOADED
        await harness.tick(requested + AUTO_SEARCH_FULL_WAIT_S + 60)
        assert await harness.finish() == [CANCELLED]
    else:
        harness.search.stop()
    assert harness.issues[ISSUE_ID]["translation_key"] == NEAR_KEY
    if way != "stop":
        event = harness.search.event_for(DEVICE)
        assert event is not None and event.retry is False


@pytest.mark.asyncio
async def test_a_restart_restores_a_finding_with_its_targets(
    harness: _Harness,
) -> None:
    start = await harness.not_found()
    harness.resolver.report = {"result": RESULT_NO_MATCH, "targets": 3}
    await harness.search.async_request_retry(DEVICE, now=start + 60)
    await harness.after_wait(start + 60)
    await harness.finish()
    await harness.search.async_request_retry(DEVICE, now=start + 7200)
    assert _Store.payload["devices"][DEVICE]["event"]["targets"] == 3

    harness.search = BeaconClockAutoSearch(harness.hass, harness.resolver)
    await harness.search.async_start()
    issue = harness.issues[ISSUE_ID]
    assert issue["translation_key"] == FOUND_KEY
    assert issue["translation_placeholders"]["targets"] == "3"


@pytest.mark.asyncio
async def test_a_stop_wins_over_a_result_that_is_ready(harness: _Harness) -> None:
    _failed_at, _task = await _requested_full_search(harness)
    harness.resolver.report = {"result": RESULT_MATCH}
    assert harness.resolver.gate is not None
    harness.resolver.gate.set()
    stopped = await harness.search.async_cancel_request(DEVICE)
    assert stopped == clock_auto_search.CANCEL_STOPPED
    assert await harness.finish() == [CANCELLED]
    event = harness.search.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    assert harness.issues[ISSUE_ID]["translation_key"] == NEAR_KEY


@pytest.mark.asyncio
async def test_a_waiting_request_outlasts_the_unload_of_one_of_two_entries(
    harness: _Harness,
) -> None:
    # Only a running search ends with its entry while another stays loaded;
    # the instance, and with it a waiting request, lives on.
    harness.second_entry()
    failed_at = await harness.not_found()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    harness.entries[ENTRY].state = ConfigEntryState.NOT_LOADED
    harness.search.entry_unloaded(ENTRY)
    event = harness.search.event_for(DEVICE)
    assert event is not None and event.retry is True
    assert harness.issues[ISSUE_ID]["translation_key"] == SEARCHING_KEY


def test_the_issue_texts_match_across_keys_in_every_language() -> None:
    import json  # noqa: PLC0415
    from pathlib import Path  # noqa: PLC0415

    base = Path(clock_auto_search.__file__).parent
    names = [
        "strings.json",
        *sorted(
            str(path.relative_to(base))
            for path in (base / "translations").glob("*.json")
        ),
    ]
    assert len(names) == 11
    for name in names:
        issues = json.loads((base / name).read_text(encoding="utf-8"))["issues"]
        flows = [
            issues[key]["fix_flow"] for key in (NEAR_KEY, FOUND_KEY, SEARCHING_KEY)
        ]
        for flow in flows:
            assert set(flow["abort"]) == ABORT_REASONS, name
            assert set(flow["step"]) == {"confirm", "stop"}, name
        # The stop step and the abort texts are the same under every key: the
        # key may change while a dialog is open.
        assert flows[0]["abort"] == flows[1]["abort"] == flows[2]["abort"], name
        assert flows[0]["step"]["stop"] == flows[1]["step"]["stop"], name
        assert flows[1]["step"]["stop"] == flows[2]["step"]["stop"], name


# C7: while no account has local Bluetooth resolution on, the repair issues of
# the clock searches go and their events stay (``delete_clock_issues``); the
# automatic search raises them again once resolution is back.


def _resolution_off(harness: _Harness) -> None:
    """Switch local Bluetooth resolution off; the release pops the search."""
    harness.options[OPT_LOCAL_EID_RESOLUTION_ENABLED] = False
    harness.search.stop()
    harness.hass.data[DOMAIN].pop(DATA_CLOCK_AUTO_SEARCH)


@pytest.mark.asyncio
async def test_a_finding_without_its_issue_shows_again_at_the_next_look(
    harness: _Harness,
) -> None:
    await harness.not_found()
    placeholders = harness.issues[ISSUE_ID]["translation_placeholders"]
    clock_auto_search.delete_clock_issues(harness.hass)
    assert ISSUE_ID not in harness.issues

    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    issue = harness.issues[ISSUE_ID]
    assert issue["translation_key"] == NEAR_KEY
    assert issue["translation_placeholders"] == placeholders


@pytest.mark.asyncio
async def test_a_new_instance_shows_the_missing_issue_at_its_start(
    harness: _Harness,
) -> None:
    await harness.not_found()
    harness.search.stop()
    clock_auto_search.delete_clock_issues(harness.hass)

    restarted = BeaconClockAutoSearch(harness.hass, harness.resolver)
    await restarted.async_start()
    assert harness.issues[ISSUE_ID]["translation_key"] == NEAR_KEY


@pytest.mark.asyncio
async def test_a_request_without_its_issue_shows_as_before_the_request(
    harness: _Harness,
) -> None:
    # Switched off for every account while a requested search waited: the
    # new instance turns the request back, and the issue says what it said
    # before the confirmation, not that a search waits.
    failed_at = await harness.not_found()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    assert harness.issues[ISSUE_ID]["translation_key"] == SEARCHING_KEY
    harness.search.stop()
    clock_auto_search.delete_clock_issues(harness.hass)

    restarted = BeaconClockAutoSearch(harness.hass, harness.resolver)
    await restarted.async_start()
    event = restarted.event_for(DEVICE)
    assert event is not None
    assert (event.state, event.retry) == (STATE_NOT_FOUND, False)
    assert harness.issues[ISSUE_ID]["translation_key"] == NEAR_KEY


@pytest.mark.asyncio
async def test_a_missing_issue_of_an_unlisted_device_stays_missing(
    harness: _Harness,
) -> None:
    await harness.not_found()
    harness.search.stop()
    clock_auto_search.delete_clock_issues(harness.hass)
    harness.resolver.identities = []

    restarted = BeaconClockAutoSearch(harness.hass, harness.resolver)
    await restarted.async_start()
    assert restarted.event_for(DEVICE) is not None
    assert ISSUE_ID not in harness.issues


@pytest.mark.asyncio
async def test_a_missing_issue_of_a_switched_off_account_stays_missing(
    harness: _Harness,
) -> None:
    await harness.not_found()
    harness.search.stop()
    clock_auto_search.delete_clock_issues(harness.hass)
    harness.options[OPT_AUTOMATIC_CLOCK_SEARCH] = False

    restarted = BeaconClockAutoSearch(harness.hass, harness.resolver)
    await restarted.async_start()
    assert ISSUE_ID not in harness.issues
    # The next look drops the event, as for any account switched off.
    await restarted.async_tick(now=NOW + AUTO_SEARCH_GRACE_S + 60)
    assert restarted.event_for(DEVICE) is None


@pytest.mark.asyncio
async def test_an_issue_the_registry_cannot_report_counts_as_open(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    await harness.not_found()
    clock_auto_search.delete_clock_issues(harness.hass)

    def _broken(_hass: Any) -> Any:
        raise RuntimeError("registry not ready")

    monkeypatch.setattr(clock_auto_search.ir, "async_get", _broken)
    await harness.tick(NOW + AUTO_SEARCH_GRACE_S + 60)
    assert ISSUE_ID not in harness.issues


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["init", "confirm", "stop"])
async def test_the_dialog_names_the_switch_while_resolution_is_off(
    harness: _Harness, step: str
) -> None:
    failed_at = await harness.not_found()
    if step == "stop":
        await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    flow = harness.flow()
    _resolution_off(harness)

    if step == "init":
        done = await flow.async_step_init()
    elif step == "confirm":
        done = await flow.async_step_confirm({})
    else:
        done = await flow.async_step_stop({})
    assert (done["type"], done["reason"]) == ("abort", "local_resolution_off")
    assert ISSUE_ID not in harness.issues


@pytest.mark.asyncio
async def test_the_dialog_without_a_device_closes_while_resolution_is_off(
    harness: _Harness,
) -> None:
    await harness.not_found()
    _resolution_off(harness)
    done = await harness.flow(None).async_step_init()
    assert (done["type"], done["reason"]) == ("abort", "local_resolution_off")
    assert ISSUE_ID in harness.issues


@pytest.mark.asyncio
async def test_a_stop_while_the_search_is_released_says_not_loaded(
    harness: _Harness,
) -> None:
    # Released during the write of the stop: the fix flow then names the
    # switch, if that is why (see the dialog tests above).
    failed_at = await harness.not_found()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    store = harness.search._store
    save = store.async_save

    async def _save_and_release(payload: Any) -> None:
        await save(payload)
        harness.search.stop()

    store.async_save = _save_and_release
    result = await harness.search.async_cancel_request(DEVICE)
    assert result == clock_auto_search.RETRY_NOT_LOADED


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["confirm", "stop"])
async def test_a_release_during_the_call_names_the_switch(
    harness: _Harness, step: str
) -> None:
    # Resolution goes off for the last account while the dialog's call saves:
    # the dialog names the switch and closes its issue.
    failed_at = await harness.not_found()
    if step == "stop":
        await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    flow = harness.flow()
    store = harness.search._store
    save = store.async_save

    async def _save_and_release(payload: Any) -> None:
        await save(payload)
        _resolution_off(harness)

    store.async_save = _save_and_release
    if step == "confirm":
        done = await flow.async_step_confirm({})
    else:
        done = await flow.async_step_stop({})
    assert (done["type"], done["reason"]) == ("abort", "local_resolution_off")
    assert ISSUE_ID not in harness.issues


@pytest.mark.asyncio
async def test_a_search_that_exists_keeps_the_not_loaded_answer(
    harness: _Harness,
) -> None:
    # Resolution off for every account, but a search is still in the bucket
    # and has not read its store yet: the dialog keeps the issue.
    await harness.not_found()
    flow = harness.flow()
    harness.options[OPT_LOCAL_EID_RESOLUTION_ENABLED] = False
    harness.search._loaded = False
    done = await flow.async_step_confirm({})
    assert (done["type"], done["reason"]) == ("abort", "integration_not_loaded")
    assert ISSUE_ID in harness.issues


@pytest.mark.asyncio
async def test_a_waiting_request_without_its_issue_shows_as_waiting(
    harness: _Harness,
) -> None:
    # A requested search that still waits, whose issue went missing (a create
    # that failed): the next look raises it with the text of a waiting search.
    failed_at = await harness.not_found()
    await harness.search.async_request_retry(DEVICE, now=failed_at + 60)
    harness.issues.pop(ISSUE_ID)
    await harness.tick(failed_at + 120)
    assert harness.issues[ISSUE_ID]["translation_key"] == SEARCHING_KEY
