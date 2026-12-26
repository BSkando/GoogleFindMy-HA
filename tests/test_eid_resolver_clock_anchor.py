# tests/test_eid_resolver_clock_anchor.py
"""Beacon clock recovery in the resolver: buffer, search, anchor, windows.

A tracker that lost power keeps a shifted clock (``docs/FMDN.md`` S3.3.1):
it is heard, but its EIDs lie outside the windows around the pairing date.
These tests drive the path that finds such a clock among the unmatched
advertisements, stores it as a ``ClockAnchor`` and builds lookup windows
from it, with the real EID derivation and a synthetic key.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from collections.abc import Iterator
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

from custom_components.googlefindmy import eid_resolver as resolver_module
from custom_components.googlefindmy.coordinator import DeviceIdentity
from custom_components.googlefindmy.eid_clock_recovery import (
    CENTRE_ANCHOR,
    CENTRE_EXPECTED,
    CENTRE_HINT,
    RESULT_CANCELLED,
    RESULT_MATCH,
    RESULT_NO_MATCH,
    RESULT_NO_TARGETS,
    SEARCH_AHEAD_DEFAULT_DAYS,
    SEARCH_TIME_BUDGET_S,
    ClockAnchor,
    HeardEid,
    anchor_epoch,
    search_clock_counter,
)
from custom_components.googlefindmy.eid_resolver import (
    CLOCK_ANCHOR_TIME_BASIS,
    CLOCK_RECOVERY_BUSY,
    CLOCK_RECOVERY_MAX_ANCHOR_CENTRES,
    CLOCK_RECOVERY_NO_EIK,
    CLOCK_RECOVERY_NO_PAIR_DATE,
    CLOCK_RECOVERY_REPORT_HEARD,
    HEARD_MATCHED,
    HEARD_MATCHED_THIS_DEVICE,
    HEARD_UNRESOLVED,
    EIDGenerationLock,
    GoogleFindMyEIDResolver,
    WorkItem,
    _anchor_fingerprint,
)
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    FHNA_COUNTER_MASK,
    MEASURED_COMPONENT_ROWS,
    ROTATION_PERIOD,
    EidVariant,
    derive_component_key,
    generate_eid_variant,
)
from custom_components.googlefindmy.SpotApi.CreateBleDevice.config import (
    mcu_fast_pair_model_id,
)
from tests.test_identity_pair_date_fallback import (
    _identities as _coordinator_identities,
)

# Synthetic keys, no relation to any real tracker.
EIK = hashlib.sha256(b"googlefindmy-test-clock-anchor-eik").digest()
OTHER_EIK = hashlib.sha256(b"googlefindmy-test-clock-anchor-other").digest()
LEGACY = EidVariant.LEGACY_SECP160R1_X20_BE

DAY = 24 * 60 * 60
NOW = 1_800_000_000
# Not a whole number of rotation windows before NOW, so that an expected
# counter left unaligned differs from the aligned one.
PAIR_DATE = NOW - 400 * DAY - 300
# The UTC calendar date of PAIR_DATE, as a report shows it.
PAIR_DAY = "2025-12-11"
# The tracker's clock fell three days and a bit behind: far outside the
# windows around the pairing date, which reach about 85 minutes.
LAG = 3 * DAY + 5_000
REGISTRY_ID = "reg-pop"


def _aligned(counter: int) -> int:
    return counter - counter % ROTATION_PERIOD


def _tracker_counter(at: int, *, lag: int = LAG) -> int:
    """Rotation-aligned counter of the simulated tracker at wall time ``at``."""
    return _aligned(at - PAIR_DATE - lag)


def _tracker_eid(at: int, *, lag: int = LAG, eik: bytes = EIK) -> bytes:
    """The EID the simulated tracker advertises at wall time ``at``."""
    return generate_eid_variant(eik, _tracker_counter(at, lag=lag), LEGACY)


def _identity(**overrides: Any) -> DeviceIdentity:
    fields: dict[str, Any] = {
        "registry_id": REGISTRY_ID,
        "canonical_id": "can-pop",
        "identity_key": EIK,
        "config_entry_id": "entry",
        "pair_date": PAIR_DATE,
    }
    fields.update(overrides)
    return DeviceIdentity(**fields)


class _Store:
    """Stand-in for ``homeassistant.helpers.storage.Store``."""

    def __init__(self, payload: Any = None) -> None:
        self.payload = payload
        self.saves = 0

    async def async_load(self) -> Any:
        return self.payload

    async def async_save(self, payload: Any) -> None:
        self.payload = payload
        self.saves += 1


class _Hass:
    """Minimal ``hass``: executor jobs run inline, scheduled work is kept."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.pending: list[asyncio.Task[Any]] = []

    async def async_add_executor_job(self, target: Any, *args: Any) -> Any:
        return target(*args)

    def async_create_background_task(
        self, coro: Any, name: str | None = None
    ) -> asyncio.Task[Any] | None:
        try:
            task = asyncio.get_running_loop().create_task(coro, name=name)
        except RuntimeError:
            # A synchronous test: nothing can run the coroutine.
            coro.close()
            return None
        self.pending.append(task)
        return task

    async_create_task = async_create_background_task

    async def drain(self) -> None:
        """Wait for everything the resolver scheduled, storage writes included."""
        while self.pending:
            await self.pending.pop(0)


class _Resolver(GoogleFindMyEIDResolver):
    """Resolver whose device list is set by the test instead of read from entries."""

    identities: list[DeviceIdentity]

    async def _collect_device_secrets(self) -> list[DeviceIdentity]:
        return list(self.identities)


def _new_resolver(
    *,
    identities: list[DeviceIdentity] | None = None,
    anchor_store: _Store | None = None,
) -> _Resolver:
    """Return a resolver on doubles, without timers and without a load task."""
    resolver = _Resolver.__new__(_Resolver)
    resolver.hass = _Hass()  # type: ignore[assignment]
    resolver._store = _Store()  # type: ignore[assignment]
    resolver._anchor_store = anchor_store or _Store()  # type: ignore[assignment]
    resolver._lookup = {}
    resolver._lookup_metadata = {}
    resolver._refresh_lock = asyncio.Lock()
    resolver._pending_refresh = False
    resolver._load_task = None
    resolver._unsub_interval = None
    resolver._unsub_alignment = None
    resolver._ensure_cache_defaults()
    resolver.identities = list(identities) if identities is not None else [_identity()]
    return resolver


def _anchor(**overrides: Any) -> ClockAnchor:
    fields: dict[str, Any] = {
        "device_id": REGISTRY_ID,
        "epoch": NOW - _tracker_counter(NOW) - ROTATION_PERIOD // 2,
        "pair_date": PAIR_DATE,
        "key_fingerprint": _anchor_fingerprint(EIK),
        "variant": LEGACY.value,
        "counter": _tracker_counter(NOW),
        "learned_at": NOW,
    }
    fields.update(overrides)
    return ClockAnchor(**fields)


@pytest.fixture(autouse=True)
def _no_rests(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the searches without their rests, which would double their time.

    The rests are covered in ``tests/test_eid_clock_recovery.py``.
    """
    defaults = search_clock_counter.__kwdefaults__
    assert defaults is not None
    monkeypatch.setitem(defaults, "pause", None)


@pytest.fixture
def at() -> Iterator[Any]:
    """Freeze the wall clock at ``NOW``; call the fixture to move it."""
    with patch("time.time", return_value=float(NOW)) as clock:

        def _set(value: int) -> None:
            clock.return_value = float(value)

        yield _set


def _hear(resolver: GoogleFindMyEIDResolver, eid: bytes, **scan: Any) -> Any:
    """Feed one advertisement to the resolver, as the BLE scanner does."""
    return resolver.resolve_eid(eid, **scan)


def _options(**overrides: Any) -> dict[str, Any]:
    """The options a report echoes, at their defaults unless overridden."""
    options: dict[str, Any] = {
        "listen_seconds": 0,
        "ahead_days": 1,
        "time_budget_seconds": SEARCH_TIME_BUDGET_S,
        "min_rssi": None,
        "include_matched": False,
        "counter_hint": None,
        "identity_keys": 1,
        "component_series": 0,
    }
    options.update(overrides)
    return options


def _recover(
    resolver: GoogleFindMyEIDResolver, identities: list[Any], **options: Any
) -> Any:
    """Start a recovery that reaches one day ahead unless the test says otherwise.

    The action's own default reaches three years ahead, about 92 000 rotation
    windows per search. These tests are about what a search does, not how far
    it goes; ``test_the_default_reach_is_three_years`` pins the default.
    """
    options.setdefault("ahead_days", 1)
    return resolver.async_recover_beacon_clock(identities, **options)


def _heard_row(**overrides: Any) -> dict[str, Any]:
    """One row of a report's ``heard`` list: a bare 20-byte EID heard now."""
    row: dict[str, Any] = {
        "rssi": None,
        "age_s": 0,
        "frame_length": 20,
        "source": HEARD_UNRESOLVED,
        "target": True,
    }
    row.update(overrides)
    return row


# ---------------------------------------------------------------------------
# The whole path
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_shifted_clock_is_recovered_and_resolves_afterwards(
    at: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Heard but unmatched, then searched, then matched on the normal path."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    eid = _tracker_eid(NOW)

    # The tracker is in range, but its EID is in no window.
    assert _hear(resolver, eid) is None

    caplog.set_level(logging.DEBUG)
    caplog.clear()
    report = await _recover(resolver, [_identity()])

    counter = _tracker_counter(NOW)
    expected = _aligned(NOW - PAIR_DATE)
    offset = counter - expected
    ahead_limit = _aligned(NOW - PAIR_DATE + DAY)
    assert report == {
        "result": RESULT_MATCH,
        "targets": 1,
        "heard_total": 1,
        "heard": [_heard_row()],
        **_options(),
        "expected_basis": "pair_date",
        "expected_counter": expected,
        "expected_zero_date": PAIR_DAY,
        "counters_checked": report["counters_checked"],
        "search_centre": expected,
        "searched_lowest": counter,
        "searched_highest": ahead_limit,
        "centres": [
            {
                "source": CENTRE_EXPECTED,
                "counter": expected,
                "searched_lowest": counter,
                "searched_highest": ahead_limit,
            }
        ],
        "variants": 4,
        "duration_s": report["duration_s"],
        "variant": LEGACY.value,
        "reversed": False,
        "counter": counter,
        "identity_key_index": 0,
        "component": None,
        "centre_source": CENTRE_EXPECTED,
        "offset_seconds": offset,
        "offset_rotations": offset // ROTATION_PERIOD,
        "offset_days": round(offset / DAY, 2),
        "direction": "behind",
        # The clock started LAG after the pairing date, three days later.
        "counter_zero_date": "2025-12-14",
        "sighting_age_s": 0,
        "target_source": HEARD_UNRESOLVED,
        "target_rssi": None,
        "anchor_stored": True,
        "resolvable_now": True,
    }
    assert -LAG - ROTATION_PERIOD < offset <= -LAG + ROTATION_PERIOD
    # Every window from the match up to one day ahead of the expectation, once.
    assert report["counters_checked"] == (
        (ahead_limit - counter) // ROTATION_PERIOD + 1
    )

    # Neither the EID nor the key reaches a log record of the recovery.
    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert eid.hex() not in logged
    assert eid.hex()[:8] not in logged
    assert EIK.hex() not in logged
    assert EIK.hex()[:8] not in logged
    info = [r for r in caplog.records if r.levelno >= logging.INFO]
    assert [r.getMessage() for r in info] == [
        f"Beacon clock recovered for device {REGISTRY_ID}: "
        f"variant={LEGACY.value} offset={offset}s (behind) "
        f"counters_checked={report['counters_checked']} "
        f"duration={report['duration_s']:.1f}s"
    ]

    # The same advertisement now resolves, and the match creates the lock
    # that tracks the clock from here on.
    match = _hear(resolver, eid)
    assert match is not None
    assert match.device_id == REGISTRY_ID
    lock = resolver._locks[REGISTRY_ID]
    assert lock.time_basis == CLOCK_ANCHOR_TIME_BASIS
    assert lock.rotation_timestamp == counter

    # Two hours on, the tracker has rotated seven times and still resolves.
    at(NOW + 2 * 3600)
    await resolver.async_refresh(wait=True)
    later = _hear(resolver, _tracker_eid(NOW + 2 * 3600))
    assert later is not None
    assert later.device_id == REGISTRY_ID


@pytest.mark.asyncio
async def test_anchor_outlives_the_lock_and_a_restart(at: Any) -> None:
    """Days later and in a new process the stored anchor alone finds the tracker."""
    store = _Store()
    first = _new_resolver(anchor_store=store)
    await first.async_refresh(wait=True)
    assert _hear(first, _tracker_eid(NOW)) is None
    report = await _recover(first, [_identity()])
    assert report["result"] == RESULT_MATCH
    await first.hass.drain()  # type: ignore[attr-defined]
    assert store.saves == 1
    first.stop()

    # A new resolver: no lock, no learned offset, only the anchor file. The
    # tracker was out of range for five days, far beyond the 90 minutes a
    # lock survives without a sighting.
    at(NOW + 5 * DAY)
    second = _new_resolver(anchor_store=store)
    await second._async_load_clock_anchors()
    await second.async_refresh(wait=True)

    match = _hear(second, _tracker_eid(NOW + 5 * DAY))

    assert match is not None
    assert match.device_id == REGISTRY_ID
    assert second._locks[REGISTRY_ID].time_basis == CLOCK_ANCHOR_TIME_BASIS


@pytest.mark.asyncio
async def test_recovery_replaces_a_lock_on_the_old_clock(at: Any) -> None:
    """Battery changed minutes ago: the lock of the old clock must not win.

    The tracker resolved on its pairing date until the battery change, so a
    lock with that basis is still alive. Its basis hint narrows the build to
    the pairing date; kept, it would leave the new anchor out of the lookup.
    """
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    assert _hear(resolver, on_time) is not None
    assert resolver._locks[REGISTRY_ID].time_basis == "pair_date"
    assert resolver._known_timebases[REGISTRY_ID] == "pair_date"

    shifted = _tracker_eid(NOW)
    assert _hear(resolver, shifted) is None
    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_MATCH
    assert report["resolvable_now"] is True
    assert REGISTRY_ID not in resolver._locks
    match = _hear(resolver, shifted)
    assert match is not None
    assert resolver._locks[REGISTRY_ID].time_basis == CLOCK_ANCHOR_TIME_BASIS
    assert resolver._locks[REGISTRY_ID].rotation_timestamp == _tracker_counter(NOW)


@pytest.mark.asyncio
async def test_clock_ahead_of_the_expectation_is_found_and_named(at: Any) -> None:
    """The search reaches one day past the expectation; a fast clock is in it."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    ahead = -10 * 3600  # ten hours fast
    assert _hear(resolver, _tracker_eid(NOW, lag=ahead)) is None

    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_MATCH
    assert report["direction"] == "ahead"
    assert 10 * 3600 - ROTATION_PERIOD < report["offset_seconds"] <= 10 * 3600
    assert report["offset_rotations"] > 0
    assert report["resolvable_now"] is True


@pytest.mark.asyncio
async def test_clock_restarted_at_zero_is_found(at: Any) -> None:
    """A tracker without a saved clock restarts at zero; that is the last try."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    since_restart = 6 * 3600
    lag = NOW - PAIR_DATE - since_restart
    assert _hear(resolver, _tracker_eid(NOW, lag=lag)) is None

    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_MATCH
    assert report["counter"] == _aligned(since_restart)
    assert report["direction"] == "behind"
    assert report["offset_days"] == pytest.approx(-(400 - 0.25), abs=0.02)
    assert report["resolvable_now"] is True


@pytest.mark.asyncio
async def test_offset_is_measured_at_the_sighting_not_at_the_call(at: Any) -> None:
    """A target heard half an hour ago is compared with the counter of then."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    heard_at = NOW
    eid = _tracker_eid(heard_at)
    assert _hear(resolver, eid) is None

    at(NOW + 30 * 60)
    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_MATCH
    assert report["sighting_age_s"] == 30 * 60
    assert report["offset_seconds"] == _tracker_counter(heard_at) - _aligned(
        heard_at - PAIR_DATE
    )
    # The anchor windows are built for "now" and still reach the old EID.
    assert report["resolvable_now"] is True
    assert resolver._clock_anchors[REGISTRY_ID].learned_at == heard_at


@pytest.mark.asyncio
async def test_secrets_date_is_the_fallback_expectation(at: Any) -> None:
    """Without a pairing date the creation date of the secrets is used."""
    identity = _identity(pair_date=None, secrets_creation_date=PAIR_DATE)
    resolver = _new_resolver(identities=[identity])
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None

    report = await _recover(resolver, [identity])

    assert report["result"] == RESULT_MATCH
    assert report["expected_basis"] == "secrets_creation_date"
    assert resolver._clock_anchors[REGISTRY_ID].pair_date is None


# ---------------------------------------------------------------------------
# Outcomes without a match
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_nothing_heard_is_reported_as_no_targets(at: Any) -> None:
    """Shortly after a start the buffer is empty: say so, search nothing."""
    resolver = _new_resolver()

    report = await _recover(resolver, [_identity()])

    assert report == {
        "result": RESULT_NO_TARGETS,
        "targets": 0,
        "heard_total": 0,
        "heard": [],
        **_options(),
        "expected_basis": "pair_date",
        "expected_counter": _aligned(NOW - PAIR_DATE),
        "expected_zero_date": PAIR_DAY,
    }
    assert resolver._clock_anchors == {}


@pytest.mark.asyncio
async def test_aged_targets_do_not_count(at: Any) -> None:
    """What was heard more than 45 minutes ago is no target any more."""
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))

    at(NOW + 46 * 60)
    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_NO_TARGETS
    assert report["targets"] == 0


@pytest.mark.asyncio
async def test_listening_collects_targets_before_the_search(at: Any) -> None:
    """``listen_seconds`` waits, and what arrives meanwhile is searched."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    eid = _tracker_eid(NOW)
    slept: list[float] = []

    async def _sleep(seconds: float) -> None:
        slept.append(seconds)
        assert _hear(resolver, eid) is None  # heard while listening

    with patch.object(resolver_module.asyncio, "sleep", _sleep):
        report = await _recover(resolver, [_identity()], listen_seconds=120)

    # Waited in steps of at most a second, each followed by the stop check.
    assert sum(slept) == 120
    assert max(slept) <= resolver_module.CLOCK_RECOVERY_LISTEN_STEP_S
    assert report["result"] == RESULT_MATCH
    assert report["listen_seconds"] == 120
    assert report["targets"] == 1


@pytest.mark.asyncio
async def test_a_stop_while_listening_cancels_the_recovery(at: Any) -> None:
    """Unloaded during the wait: nothing is searched, the result says why."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None

    async def _sleep(_seconds: float) -> None:
        resolver._stopped = True

    with patch.object(resolver_module.asyncio, "sleep", _sleep):
        report = await _recover(resolver, [_identity()], listen_seconds=120)

    assert report == {"result": RESULT_CANCELLED}
    assert resolver._clock_anchors == {}


@pytest.mark.asyncio
async def test_home_assistant_stopping_while_listening_cancels_the_recovery(
    at: Any,
) -> None:
    """Shutdown does not unload the entry, so only the stop event can end it.

    The event fires during the wait; no search may start after it, since the
    thread would hold the executor until its budget ends.
    """
    resolver = _new_resolver()
    bus = _Bus()
    resolver.hass.bus = bus  # type: ignore[attr-defined]
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None
    jobs: list[Any] = []

    async def _job(target: Any, *args: Any) -> Any:
        jobs.append(target)
        return target(*args)

    async def _sleep(_seconds: float) -> None:
        for listener in bus.listeners:
            listener(object())

    resolver.hass.async_add_executor_job = _job  # type: ignore[method-assign]
    with patch.object(resolver_module.asyncio, "sleep", _sleep):
        report = await _recover(resolver, [_identity()], listen_seconds=120)

    assert report == {"result": RESULT_CANCELLED}
    assert jobs == []
    assert resolver._clock_anchors == {}
    # A listener that fired is gone already; it is not removed twice.
    assert (bus.listened, bus.removed) == (
        [resolver_module.EVENT_HOMEASSISTANT_STOP],
        0,
    )
    assert resolver._clock_search_stop is None


@pytest.mark.asyncio
async def test_a_recovery_started_during_shutdown_does_not_search(at: Any) -> None:
    """The stop event has fired already; it will not come again."""
    resolver = _new_resolver()
    bus = _Bus()
    resolver.hass.bus = bus  # type: ignore[attr-defined]
    resolver.hass.is_stopping = True  # type: ignore[attr-defined]
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None
    jobs: list[Any] = []

    async def _job(target: Any, *args: Any) -> Any:
        jobs.append(target)
        return target(*args)

    resolver.hass.async_add_executor_job = _job  # type: ignore[method-assign]
    report = await _recover(resolver, [_identity()])

    assert report == {"result": RESULT_CANCELLED}
    assert jobs == []
    assert resolver._clock_anchors == {}
    assert bus.listened == []


@pytest.mark.asyncio
async def test_a_stopped_resolver_searches_nothing_without_a_wait(at: Any) -> None:
    """The check before the search does not depend on ``listen_seconds``."""
    resolver = _new_resolver()
    bus = _Bus()
    resolver.hass.bus = bus  # type: ignore[attr-defined]
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None
    resolver._stopped = True
    jobs: list[Any] = []

    async def _job(target: Any, *args: Any) -> Any:
        jobs.append(target)
        return target(*args)

    resolver.hass.async_add_executor_job = _job  # type: ignore[method-assign]
    report = await _recover(resolver, [_identity()])

    assert report == {"result": RESULT_CANCELLED}
    assert jobs == []
    # The listener that never fired is removed again.
    assert (bus.listened, bus.removed) == (
        [resolver_module.EVENT_HOMEASSISTANT_STOP],
        1,
    )
    assert resolver._clock_search_stop is None


class _UnreadableStore(_Store):
    async def async_load(self) -> Any:
        raise RuntimeError("unsupported storage version")


@pytest.mark.asyncio
async def test_an_unreadable_anchor_file_leaves_matching_running(
    at: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Anchors are optional: the resolver runs without them and keeps the file."""
    store = _UnreadableStore([_anchor().to_dict()])
    resolver = _new_resolver(anchor_store=store)

    await resolver._async_load_clock_anchors()
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    assert _hear(resolver, on_time) is not None
    assert _hear(resolver, _tracker_eid(NOW)) is None
    report = await _recover(resolver, [_identity()])
    await resolver.hass.drain()  # type: ignore[attr-defined]

    # The new anchor serves in memory; the unread file stays as it was.
    assert report["anchor_stored"] is True
    assert REGISTRY_ID in resolver._clock_anchors
    assert store.saves == 0
    assert store.payload == [_anchor().to_dict()]
    assert "could not be loaded (RuntimeError)" in caplog.text


@pytest.mark.asyncio
async def test_foreign_advertisements_give_no_match_and_no_anchor(at: Any) -> None:
    """Only other trackers were heard: the whole range is searched in vain."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW, eik=OTHER_EIK)) is None

    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_NO_MATCH
    assert report["targets"] == 1
    assert report["searched_lowest"] == 0
    assert report["searched_highest"] == _aligned(NOW - PAIR_DATE + DAY)
    assert "counter" not in report
    assert "anchor_stored" not in report
    assert resolver._clock_anchors == {}
    # The foreign EID stays a target for the next device that is searched.
    assert len(resolver._unresolved_eids) == 1


@pytest.mark.parametrize("key", [None, b"", b"\x01" * 16, "not-a-key"])
@pytest.mark.asyncio
async def test_missing_identity_key_is_reported(at: Any, key: Any) -> None:
    """Without a 32-byte identity key there is nothing to derive EIDs from."""
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))

    report = await _recover(resolver, [_identity(identity_key=key)])

    assert report == {"result": CLOCK_RECOVERY_NO_EIK}


@pytest.mark.parametrize(
    "dates",
    [
        {"pair_date": None, "secrets_creation_date": None},
        {"pair_date": 0, "secrets_creation_date": 0},
        {"pair_date": NOW + DAY, "secrets_creation_date": None},
    ],
)
@pytest.mark.asyncio
async def test_missing_provisioning_date_is_reported(
    at: Any, dates: dict[str, Any]
) -> None:
    """Without a date in the past the search has no range."""
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))

    report = await _recover(resolver, [_identity(**dates)])

    assert report == {"result": CLOCK_RECOVERY_NO_PAIR_DATE}


@pytest.mark.asyncio
async def test_second_search_is_refused_while_one_runs(at: Any) -> None:
    """One search at a time; the second caller is told at once."""
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))
    release = asyncio.Event()
    started = asyncio.Event()

    async def _slow_job(target: Any, *args: Any) -> Any:
        started.set()
        await release.wait()
        return target(*args)

    resolver.hass.async_add_executor_job = _slow_job  # type: ignore[method-assign]
    first = asyncio.create_task(_recover(resolver, [_identity()]))
    await started.wait()

    assert await _recover(resolver, [_identity()]) == {"result": CLOCK_RECOVERY_BUSY}

    release.set()
    assert (await first)["result"] == RESULT_MATCH
    # The lock is free again.
    assert (await _recover(resolver, [_identity()]))["result"] == RESULT_NO_TARGETS


@pytest.mark.asyncio
async def test_cancelling_the_caller_stops_the_search_thread(at: Any) -> None:
    """The executor thread cannot be cancelled; the stop flag ends it."""
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))
    seen: dict[str, Any] = {}

    async def _cancelled_job(target: Any, *args: Any) -> Any:
        seen["stop"] = target.keywords["stop"]
        raise asyncio.CancelledError

    resolver.hass.async_add_executor_job = _cancelled_job  # type: ignore[method-assign]

    with pytest.raises(asyncio.CancelledError):
        await _recover(resolver, [_identity()])

    assert seen["stop"].is_set()
    assert resolver._clock_anchors == {}
    assert not resolver._clock_search_lock.locked()


@pytest.mark.asyncio
async def test_stopping_the_resolver_stops_a_running_search(at: Any) -> None:
    """An unload during a search ends it; nothing is written afterwards."""
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))
    release = asyncio.Event()
    started = asyncio.Event()

    async def _slow_job(target: Any, *args: Any) -> Any:
        started.set()
        await release.wait()
        return target(*args)

    resolver.hass.async_add_executor_job = _slow_job  # type: ignore[method-assign]
    search = asyncio.create_task(_recover(resolver, [_identity()]))
    await started.wait()
    assert resolver._clock_search_stop is not None

    resolver.stop()
    release.set()
    report = await search

    assert report["result"] == RESULT_CANCELLED
    assert report["counters_checked"] == 0
    assert resolver._clock_anchors == {}
    assert resolver._clock_search_stop is None


@pytest.mark.asyncio
async def test_a_requested_search_is_stopped_while_it_listens(at: Any) -> None:
    """The action ``stop_beacon_clock_search`` ends the wait before the search."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None
    stopped: list[bool] = []

    async def _sleep(_seconds: float) -> None:
        stopped.append(resolver.stop_requested_clock_search())

    with patch.object(resolver_module.asyncio, "sleep", _sleep):
        report = await _recover(resolver, [_identity()], listen_seconds=120)

    # One step of the wait, then the end; the resolver itself goes on.
    assert stopped == [True]
    assert report == {"result": RESULT_CANCELLED}
    assert resolver._stopped is False
    assert (await _recover(resolver, [_identity()]))["result"] == RESULT_MATCH


@pytest.mark.asyncio
@pytest.mark.parametrize("automatic", [False, True])
async def test_only_a_requested_search_is_stopped_by_request(
    at: Any, automatic: bool
) -> None:
    """The flag alone would only defer an automatic search, so it is left alone."""
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))
    release = asyncio.Event()
    started = asyncio.Event()

    async def _slow_job(target: Any, *args: Any) -> Any:
        started.set()
        await release.wait()
        return target(*args)

    resolver.hass.async_add_executor_job = _slow_job  # type: ignore[method-assign]
    search = asyncio.create_task(_recover(resolver, [_identity()], automatic=automatic))
    await started.wait()

    # A second call finds the search still ending and says the same.
    answers = [resolver.stop_requested_clock_search() for _ in range(2)]
    release.set()
    report = await search

    assert answers == [not automatic] * 2
    assert report["result"] == (RESULT_MATCH if automatic else RESULT_CANCELLED)
    assert "automatic" not in report
    # Ended: nothing is left to stop, and the next search is a new one.
    assert resolver.stop_requested_clock_search() is False


@pytest.mark.asyncio
async def test_a_stop_without_a_search_changes_nothing(at: Any) -> None:
    """Also on a resolver that lacks the fields, as after a bypassed init."""
    resolver = _new_resolver()
    for name in ("_clock_search_stop", "_clock_search_automatic"):
        if hasattr(resolver, name):
            delattr(resolver, name)
    assert resolver.stop_requested_clock_search() is False
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))
    assert (await _recover(resolver, [_identity()]))["result"] == RESULT_MATCH


@pytest.mark.asyncio
async def test_a_match_returned_after_stop_is_not_applied(at: Any) -> None:
    """The thread reads its stop flag only now and then and may still match.

    An unload that lands while the search thread holds a match must not let
    that match through: the stopped resolver has emptied its anchors, so
    storing one would replace the anchor file, and every other anchor in it,
    with this one alone.
    """
    other = _anchor(device_id="reg-other")
    store = _Store([other.to_dict()])
    resolver = _new_resolver(anchor_store=store)
    await resolver._async_load_clock_anchors()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))

    async def _stopped_while_running(target: Any, *args: Any) -> Any:
        outcome = target(*args)
        assert outcome.result == RESULT_MATCH
        resolver.stop()
        return outcome

    resolver.hass.async_add_executor_job = _stopped_while_running  # type: ignore[method-assign]
    report = await _recover(resolver, [_identity()])
    await resolver.hass.drain()  # type: ignore[attr-defined]

    assert report["result"] == RESULT_CANCELLED
    assert report["counters_checked"] > 0
    for field in ("counter", "variant", "anchor_stored", "resolvable_now"):
        assert field not in report
    assert resolver._clock_anchors == {}
    assert store.payload == [other.to_dict()]
    assert store.saves == 0


@pytest.mark.asyncio
async def test_a_stopped_resolver_does_not_write_the_anchor_file(at: Any) -> None:
    """A save that runs after ``stop()`` would write the emptied memory."""
    store = _Store([_anchor().to_dict()])
    resolver = _new_resolver(anchor_store=store)
    await resolver._async_load_clock_anchors()

    pending = resolver._async_save_clock_anchors()
    resolver.stop()
    await pending
    resolver._schedule_clock_anchor_save()
    await resolver.hass.drain()  # type: ignore[attr-defined]

    assert store.payload == [_anchor().to_dict()]
    assert store.saves == 0


@pytest.mark.asyncio
async def test_a_stopped_resolver_forgets_the_leads_of_its_anchors(at: Any) -> None:
    """They are read against the anchors, which are gone as well."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    assert resolver._anchor_wall_leads

    resolver.stop()

    assert resolver._anchor_wall_leads == {}


# ---------------------------------------------------------------------------
# Options of a search: reach ahead, time budget
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_clock_far_ahead_needs_the_reach_to_be_widened(at: Any) -> None:
    """Twenty days fast: outside a reach of one day, inside a wider one.

    The case of a tracker that keeps counting across a new provisioning, so
    that its clock is older than its pairing date.
    """
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    fast = 20 * DAY
    eid = _tracker_eid(NOW, lag=-fast)
    assert _hear(resolver, eid) is None

    narrow = await _recover(resolver, [_identity()], ahead_days=1)

    assert narrow["result"] == RESULT_NO_MATCH
    assert narrow["ahead_days"] == 1
    assert narrow["searched_highest"] == _aligned(NOW - PAIR_DATE + DAY)
    assert "counter_zero_date" not in narrow
    assert resolver._clock_anchors == {}

    widened = await _recover(resolver, [_identity()], ahead_days=30)

    assert widened["result"] == RESULT_MATCH
    assert widened["ahead_days"] == 30
    assert widened["direction"] == "ahead"
    assert widened["offset_days"] == pytest.approx(20, abs=0.02)
    # Twenty days before the pairing date: the clock is older than the pairing.
    assert widened["expected_zero_date"] == PAIR_DAY
    assert widened["counter_zero_date"] == "2025-11-21"
    assert widened["counter"] == _tracker_counter(NOW, lag=-fast)
    # Nearest first: the search went as far behind as ahead, not to zero.
    expected = _aligned(NOW - PAIR_DATE)
    assert widened["searched_highest"] == widened["counter"]
    assert expected - widened["searched_lowest"] == pytest.approx(
        widened["counter"] - expected, abs=ROTATION_PERIOD
    )
    assert widened["resolvable_now"] is True
    assert _hear(resolver, eid) is not None


@pytest.mark.asyncio
async def test_the_default_reach_is_three_years(at: Any) -> None:
    """Without ``ahead_days`` a search reaches three years past the expectation.

    Far enough for a tracker that has counted since it was first set up and
    was paired anew later; the search itself is stopped at once here.
    """
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW, eik=OTHER_EIK), float(NOW))
    seen: dict[str, Any] = {}

    async def _recording_job(target: Any, *args: Any) -> Any:
        seen.update(target.keywords)
        target.keywords["stop"].set()
        return target(*args)

    resolver.hass.async_add_executor_job = _recording_job  # type: ignore[method-assign]

    report = await resolver.async_recover_beacon_clock([_identity()])

    assert SEARCH_AHEAD_DEFAULT_DAYS == 3 * 365
    assert report["ahead_days"] == SEARCH_AHEAD_DEFAULT_DAYS
    assert seen["upper"] == NOW - PAIR_DATE + 3 * 365 * DAY
    assert seen["time_budget"] == SEARCH_TIME_BUDGET_S


@pytest.mark.asyncio
async def test_search_options_reach_the_search(at: Any) -> None:
    """Reach and time budget are passed on as given."""
    resolver = _new_resolver()
    resolver._unresolved_eids.note(_tracker_eid(NOW, eik=OTHER_EIK), float(NOW))
    seen: dict[str, Any] = {}

    async def _recording_job(target: Any, *args: Any) -> Any:
        seen.update(target.keywords)
        seen["keys"] = target.args[0]
        target.keywords["stop"].set()  # nothing to compute for this test
        return target(*args)

    resolver.hass.async_add_executor_job = _recording_job  # type: ignore[method-assign]

    report = await _recover(
        resolver, [_identity()], ahead_days=3650, time_budget_seconds=3600
    )

    expected_now = NOW - PAIR_DATE
    assert seen["centre"] == expected_now
    assert seen["upper"] == expected_now + 3650 * DAY
    assert seen["time_budget"] == 3600
    assert [(key.index, key.component) for key in seen["keys"]] == [(0, None)]
    assert report["ahead_days"] == 3650
    assert report["time_budget_seconds"] == 3600


@pytest.mark.asyncio
async def test_anchor_of_a_counter_above_the_unix_time_builds_windows() -> None:
    """A learned epoch before 1970 is a valid anchor, not an invalid date.

    The whole 32-bit counter can be searched; a counter above the Unix time
    gives an epoch below zero, which the checks for reported dates reject.
    """
    resolver = _new_resolver()
    counter = _aligned(NOW + 700_000_000)
    resolver._clock_anchors[REGISTRY_ID] = _anchor(
        epoch=NOW - counter - ROTATION_PERIOD // 2, counter=counter
    )
    assert resolver._clock_anchors[REGISTRY_ID].epoch < 0

    by_basis, invalid_hint = _relative_windows(resolver, _work_item(resolver))

    assert invalid_hint is False
    timestamps = [w.timestamp for w in by_basis[CLOCK_ANCHOR_TIME_BASIS].windows]
    assert counter in timestamps


# ---------------------------------------------------------------------------
# Which advertisements are targets: signal strength, matched ones
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_min_rssi_narrows_the_targets_to_the_tracker_at_the_scanner(
    at: Any,
) -> None:
    """Only what was heard strongly enough is searched for; the rest is listed."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    own = _tracker_eid(NOW)
    foreign = _tracker_eid(NOW, eik=OTHER_EIK)
    unmeasured = _tracker_eid(NOW - 2 * ROTATION_PERIOD, eik=OTHER_EIK)
    assert _hear(resolver, own, rssi=-41) is None
    assert _hear(resolver, foreign, rssi=-83) is None
    assert _hear(resolver, unmeasured) is None

    report = await _recover(resolver, [_identity()], min_rssi=-50)

    assert report["result"] == RESULT_MATCH
    assert report["min_rssi"] == -50
    assert report["targets"] == 1
    assert report["heard_total"] == 3
    # Strongest first; an advertisement without a strength comes last and is
    # no target once a minimum is asked for.
    assert report["heard"] == [
        _heard_row(rssi=-41),
        _heard_row(rssi=-83, target=False),
        _heard_row(target=False),
    ]
    assert report["target_rssi"] == -41
    assert report["target_source"] == HEARD_UNRESOLVED


@pytest.mark.asyncio
async def test_min_rssi_includes_an_advertisement_of_exactly_that_strength(
    at: Any,
) -> None:
    """``min_rssi`` means this strength or stronger."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW), rssi=-50) is None

    report = await _recover(resolver, [_identity()], min_rssi=-50)

    assert report["result"] == RESULT_MATCH
    assert report["targets"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("rotations", [-1, 1])
async def test_a_clock_one_rotation_off_counts_as_expected(
    at: Any, rotations: int
) -> None:
    """A rotation late or early is within tolerance: no recovery, no anchor."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    off = generate_eid_variant(
        EIK, _aligned(NOW - PAIR_DATE) + rotations * ROTATION_PERIOD, LEGACY
    )
    _hear(resolver, off)

    report = await _recover(resolver, [_identity()], include_matched=True)

    assert report["result"] == RESULT_MATCH
    assert report["offset_seconds"] == rotations * ROTATION_PERIOD
    assert report["direction"] == "as_expected"
    assert report["anchor_stored"] is False


@pytest.mark.asyncio
async def test_a_weakly_heard_tracker_is_no_target_under_min_rssi(at: Any) -> None:
    """The tracker is in the buffer but too weak: no targets, and visibly so."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW), rssi=-72) is None

    report = await _recover(resolver, [_identity()], min_rssi=-50)

    assert report["result"] == RESULT_NO_TARGETS
    assert report["targets"] == 0
    assert report["heard_total"] == 1
    assert report["heard"] == [_heard_row(rssi=-72, target=False)]
    assert "counters_checked" not in report


@pytest.mark.asyncio
async def test_the_report_shows_no_eid_of_what_was_heard(at: Any) -> None:
    """Signal, age and length of each advertisement, nothing that names it."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    own = _tracker_eid(NOW)
    foreign = _tracker_eid(NOW, eik=OTHER_EIK)
    # As the scanner hands it over: frame type, EID, hashed flags.
    assert _hear(resolver, b"\x40" + own + b"\x00", rssi=-30) is None
    assert _hear(resolver, b"\x40" + foreign + b"\x00", rssi=-60) is None
    at(NOW + 90)

    report = await _recover(resolver, [_identity()])

    assert report["heard"] == [
        _heard_row(rssi=-30, age_s=90, frame_length=22),
        _heard_row(rssi=-60, age_s=90, frame_length=22),
    ]
    shown = repr(report)
    for eid in (own, foreign):
        assert eid.hex() not in shown
        assert eid.hex()[:8] not in shown
        assert repr(eid) not in shown
    assert EIK.hex()[:8] not in shown


@pytest.mark.asyncio
async def test_the_heard_list_is_capped_and_strongest_first(at: Any) -> None:
    """A busy neighbourhood does not make the response long."""
    resolver = _new_resolver()
    for index in range(CLOCK_RECOVERY_REPORT_HEARD + 15):
        resolver._unresolved_eids.note(
            index.to_bytes(20, "big"), float(NOW), rssi=-100 + index
        )
    resolver.hass.async_add_executor_job = _cancelled_search  # type: ignore[method-assign]

    report = await _recover(resolver, [_identity()])

    strengths = [row["rssi"] for row in report["heard"]]
    assert report["heard_total"] == CLOCK_RECOVERY_REPORT_HEARD + 15
    assert report["targets"] == CLOCK_RECOVERY_REPORT_HEARD + 15
    assert len(strengths) == CLOCK_RECOVERY_REPORT_HEARD
    assert strengths == sorted(strengths, reverse=True)
    assert strengths[0] == -100 + CLOCK_RECOVERY_REPORT_HEARD + 14


async def _cancelled_search(target: Any, *args: Any) -> Any:
    """Executor double: run the search with its stop flag set, so it does no work."""
    target.keywords["stop"].set()
    return target(*args)


@pytest.mark.asyncio
async def test_cross_check_finds_a_tracker_that_resolves_normally(at: Any) -> None:
    """``include_matched``: a healthy tracker must match with an offset near zero.

    The proof that the search works, independent of any shifted tracker. It
    stores nothing: the clock is known, and the lock stays as it is.
    """
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    assert _hear(resolver, on_time, rssi=-55) is not None
    lock = resolver._locks[REGISTRY_ID]
    await resolver.hass.drain()  # type: ignore[attr-defined]  # the lock's own save

    without = await _recover(resolver, [_identity()])
    report = await _recover(resolver, [_identity()], include_matched=True)

    assert without["result"] == RESULT_NO_TARGETS
    assert report["result"] == RESULT_MATCH
    assert report["include_matched"] is True
    assert report["heard"] == [_heard_row(rssi=-55, source=HEARD_MATCHED_THIS_DEVICE)]
    assert report["counters_checked"] == 1
    assert report["offset_seconds"] == 0
    assert report["direction"] == "as_expected"
    assert report["target_source"] == HEARD_MATCHED_THIS_DEVICE
    assert report["anchor_stored"] is False
    assert report["resolvable_now"] is True
    assert resolver._clock_anchors == {}
    assert resolver._locks[REGISTRY_ID] is lock
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_cross_check_does_not_match_another_tracker(at: Any) -> None:
    """A matched advertisement of another device is a target that never fits."""
    other = _identity(registry_id="reg-other", canonical_id="can-other")
    resolver = _new_resolver(identities=[_identity(identity_key=OTHER_EIK), other])
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    match = _hear(resolver, on_time)
    assert match is not None
    assert match.device_id == "reg-other"

    report = await _recover(
        resolver, [_identity(identity_key=OTHER_EIK)], include_matched=True
    )

    assert report["result"] == RESULT_NO_MATCH
    assert report["heard"] == [_heard_row(source=HEARD_MATCHED)]
    assert resolver._clock_anchors == {}


@pytest.mark.asyncio
async def test_cross_check_on_another_devices_advertisement_stores_nothing(
    at: Any,
) -> None:
    """``include_matched``: an EID the lookup gave to another device is no anchor.

    Here another device carries the same key on another pairing date, so
    the tracker's EID resolves to it and, for this device, lies days behind
    the expectation. The search finds it; nothing is stored and no lock of
    this device is cleared.
    """
    other = _identity(
        registry_id="reg-other", canonical_id="can-other", pair_date=PAIR_DATE + LAG
    )
    resolver = _new_resolver(identities=[other])
    await resolver.async_refresh(wait=True)
    eid = _tracker_eid(NOW)
    match = _hear(resolver, eid)
    assert match is not None
    assert match.device_id == "reg-other"
    await resolver.hass.drain()  # type: ignore[attr-defined]  # the lock's own save
    locks = dict(resolver._locks)

    report = await _recover(resolver, [_identity()], include_matched=True)

    assert report["result"] == RESULT_MATCH
    assert report["target_source"] == HEARD_MATCHED
    assert report["direction"] == "behind"
    assert report["anchor_stored"] is False
    assert report["resolvable_now"] is False
    assert resolver._clock_anchors == {}
    assert resolver._locks == locks
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_an_unmatched_advertisement_at_the_expected_clock_stores_nothing(
    at: Any,
) -> None:
    """A clock where the pairing date puts it needs no anchor.

    Such an advertisement may have gone unmatched before the lookup held the
    device's key. An anchor would add nothing the pairing date windows do
    not build, and storing it would clear the device's lock.
    """
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    assert _hear(resolver, on_time) is not None
    lock = resolver._locks[REGISTRY_ID]
    await resolver.hass.drain()  # type: ignore[attr-defined]  # the lock's own save
    resolver._unresolved_eids.note(on_time, float(NOW))

    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_MATCH
    assert report["target_source"] == HEARD_UNRESOLVED
    assert report["direction"] == "as_expected"
    assert report["anchor_stored"] is False
    assert report["resolvable_now"] is True
    assert resolver._clock_anchors == {}
    assert resolver._locks[REGISTRY_ID] is lock
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_resolvable_now_holds_after_a_long_search(at: Any) -> None:
    """The matched EID is old by the end of a long search; its windows are not.

    It was heard 40 minutes before the call and the search ran for three
    hours: the windows around the end of the search have left the EID
    behind, the windows the anchor builds at the time of the sighting
    contain its counter.
    """
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    heard_at = NOW - 40 * 60
    eid = _tracker_eid(heard_at)
    resolver._unresolved_eids.note(eid, float(heard_at))

    async def _three_hours(target: Any, *args: Any) -> Any:
        outcome = target(*args)
        at(NOW + 3 * 60 * 60)
        return outcome

    resolver.hass.async_add_executor_job = _three_hours  # type: ignore[method-assign]
    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_MATCH
    assert report["anchor_stored"] is True
    assert eid not in resolver._lookup
    assert report["resolvable_now"] is True


@pytest.mark.asyncio
async def test_resolvable_now_reads_the_windows_of_the_key_that_matched(
    at: Any,
) -> None:
    """Two candidate keys, the tracker uses the second: its windows decide.

    As in the long search above, the lookup has moved past the matched EID,
    so only the windows built for the time of the sighting can show it. The
    anchor builds windows for the key it was learned under alone; those of
    the other candidate key never contain the found counter.
    """
    candidates = [_identity(identity_key=OTHER_EIK), _identity()]
    resolver = _new_resolver(identities=candidates)
    await resolver.async_refresh(wait=True)
    heard_at = NOW - 40 * 60
    resolver._unresolved_eids.note(_tracker_eid(heard_at), float(heard_at))

    async def _three_hours(target: Any, *args: Any) -> Any:
        outcome = target(*args)
        at(NOW + 3 * 60 * 60)
        return outcome

    resolver.hass.async_add_executor_job = _three_hours  # type: ignore[method-assign]
    report = await _recover(resolver, candidates)

    assert report["result"] == RESULT_MATCH
    assert report["identity_key_index"] == 1
    assert report["anchor_stored"] is True
    assert report["resolvable_now"] is True


@pytest.mark.asyncio
async def test_a_match_the_regular_path_cannot_build_is_not_resolvable_now(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No windows for an identity without a config entry: not resolvable.

    The search needs only the key and finds the clock; the regular path
    builds no work item for such an identity, so ``resolvable_now`` must
    not promise that the tracker resolves from now on. The lookup holds
    another tracker only.
    """
    other = _identity(registry_id="reg-other", identity_key=OTHER_EIK)
    resolver = _new_resolver(identities=[other])
    monkeypatch.setattr(
        resolver_module.dr, "async_get", lambda _hass: _Registry({REGISTRY_ID})
    )
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None

    report = await _recover(resolver, [_identity(config_entry_id=None)])

    assert report["result"] == RESULT_MATCH
    assert report["anchor_stored"] is True
    assert report["resolvable_now"] is False


@pytest.mark.asyncio
async def test_a_matched_advertisement_is_no_unresolved_target_any_more(
    at: Any,
) -> None:
    """Once an EID resolves it leaves the unresolved targets by itself."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    resolver._unresolved_eids.note(on_time, float(NOW - 60))

    assert _hear(resolver, on_time) is not None

    assert len(resolver._unresolved_eids) == 0
    assert resolver._matched_eids.targets(float(NOW)) == {
        on_time: HeardEid(float(NOW), None, len(on_time), (REGISTRY_ID,))
    }


# ---------------------------------------------------------------------------
# Every key the resolver would use: candidate keys, component series
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_every_candidate_identity_key_is_searched(at: Any) -> None:
    """A device with two candidate keys: the tracker uses the second one.

    The coordinator reports one identity per candidate key. The anchor
    belongs to the key that matched and survives the refresh, in which the
    work item of the other candidate sees a key that is not the anchor's.
    """
    candidates = [_identity(identity_key=OTHER_EIK), _identity()]
    resolver = _new_resolver(identities=candidates)
    await resolver.async_refresh(wait=True)
    eid = _tracker_eid(NOW)
    assert _hear(resolver, eid) is None

    report = await _recover(resolver, candidates)

    assert report["result"] == RESULT_MATCH
    assert report["identity_keys"] == 2
    assert report["identity_key_index"] == 1
    assert report["variants"] == 8
    assert report["resolvable_now"] is True
    anchor = resolver._clock_anchors[REGISTRY_ID]
    assert anchor.key_fingerprint == _anchor_fingerprint(EIK)

    # Later refreshes keep the anchor, and the tracker keeps resolving.
    at(NOW + 2 * 3600)
    await resolver.async_refresh(wait=True)
    assert resolver._clock_anchors == {REGISTRY_ID: anchor}
    assert _hear(resolver, _tracker_eid(NOW + 2 * 3600)) is not None


@pytest.mark.asyncio
async def test_the_same_key_twice_is_searched_once(at: Any) -> None:
    """Duplicate identities add no work and no second key to the report."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None

    report = await _recover(resolver, [_identity(), _identity()])

    assert report["result"] == RESULT_MATCH
    assert report["identity_keys"] == 1
    assert report["variants"] == 4


@pytest.mark.asyncio
async def test_identities_of_another_device_are_ignored(at: Any) -> None:
    """A caller's mix-up cannot attribute one tracker's clock to another."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None
    stranger = _identity(registry_id="reg-other", identity_key=EIK)

    report = await _recover(resolver, [_identity(identity_key=OTHER_EIK), stranger])

    assert report["result"] == RESULT_NO_MATCH
    assert report["identity_keys"] == 1
    assert resolver._clock_anchors == {}


@pytest.mark.asyncio
async def test_no_identities_is_reported_as_no_key(at: Any) -> None:
    """An empty list is the same as a device without a key."""
    resolver = _new_resolver()

    assert await _recover(resolver, []) == {"result": CLOCK_RECOVERY_NO_EIK}


@pytest.mark.asyncio
async def test_component_series_of_a_multi_component_device_is_searched(
    at: Any,
) -> None:
    """A device with several FMDN components advertises series EIDs too.

    The resolver builds them from the series key; the search uses the same
    keys, so a shifted clock is found on a series EID as well, and the anchor
    then brings the series into the lookup.
    """
    identity = _identity(trackable_components=2)
    resolver = _new_resolver(identities=[identity])
    await resolver.async_refresh(wait=True)
    component = MEASURED_COMPONENT_ROWS[1]
    series_eid = _tracker_eid(NOW, eik=derive_component_key(EIK, component))
    assert _hear(resolver, series_eid) is None

    report = await _recover(resolver, [identity])

    assert report["result"] == RESULT_MATCH
    assert report["component_series"] == len(MEASURED_COMPONENT_ROWS)
    assert report["component"] == component
    assert report["variants"] == 4 + len(MEASURED_COMPONENT_ROWS)
    assert report["resolvable_now"] is True
    # The anchor is filed under the identity key, as the resolver's lookup is.
    assert resolver._clock_anchors[REGISTRY_ID].key_fingerprint == (
        _anchor_fingerprint(EIK)
    )
    match = _hear(resolver, series_eid)
    assert match is not None
    assert match.component == component


@pytest.mark.asyncio
async def test_an_ordinary_tracker_gets_no_component_series(at: Any) -> None:
    """One component: only the identity key is searched."""
    single = _identity(trackable_components=1)
    resolver = _new_resolver(identities=[single])
    await resolver.async_refresh(wait=True)
    series_eid = _tracker_eid(NOW, eik=derive_component_key(EIK, 1))
    assert _hear(resolver, series_eid) is None

    report = await _recover(resolver, [single])

    assert report["result"] == RESULT_NO_MATCH
    assert report["component_series"] == 0
    assert report["variants"] == 4


@pytest.mark.asyncio
async def test_anchor_of_one_candidate_key_survives_the_other_candidates() -> None:
    """Several work items per device: only the anchor's own key gets its windows."""
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    items = resolver._collect_work_items(
        [_identity(identity_key=OTHER_EIK), _identity()], now_unix=NOW
    )

    assert [item.clock_anchor_epoch for item in items] == [None, _anchor().epoch]
    assert resolver._clock_anchors == {REGISTRY_ID: _anchor()}
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# What is remembered as a target
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_only_unmatched_advertisements_become_targets(at: Any) -> None:
    """A resolved advertisement is no target; an unresolved one is, once."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)

    assert _hear(resolver, on_time) is not None
    assert len(resolver._unresolved_eids) == 0

    shifted = _tracker_eid(NOW)
    assert _hear(resolver, shifted) is None
    assert _hear(resolver, shifted) is None
    assert resolver._unresolved_eids.targets(float(NOW)) == {
        shifted: HeardEid(float(NOW), None, len(shifted))
    }


@pytest.mark.asyncio
async def test_a_payload_read_only_by_the_sliding_window_gives_no_target(
    at: Any,
) -> None:
    """A slice of the sliding window is a search position, not an EID.

    The payload has no frame byte at either place one is read, so only the
    sliding window produces candidates; none of them becomes a target.
    """
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    payload = bytes(range(100, 130))

    assert _hear(resolver, payload) is None

    assert len(resolver._unresolved_eids) == 0
    report = await _recover(resolver, [_identity()])
    assert report["result"] == RESULT_NO_TARGETS
    assert report["heard_total"] == 0


@pytest.mark.asyncio
async def test_stop_forgets_targets_and_keeps_the_stored_anchors(at: Any) -> None:
    """Unloading clears memory; the anchor file is left for the next start."""
    store = _Store([_anchor().to_dict()])
    resolver = _new_resolver(anchor_store=store)
    await resolver._async_load_clock_anchors()
    resolver._unresolved_eids.note(_tracker_eid(NOW), float(NOW))
    resolver._matched_eids.note(_tracker_eid(NOW, eik=OTHER_EIK), float(NOW))

    resolver.stop()

    assert len(resolver._unresolved_eids) == 0
    assert len(resolver._matched_eids) == 0
    assert resolver._clock_anchors == {}
    assert store.payload == [_anchor().to_dict()]
    assert store.saves == 0


# ---------------------------------------------------------------------------
# Anchor windows
# ---------------------------------------------------------------------------


def _work_item(
    resolver: GoogleFindMyEIDResolver, identity: DeviceIdentity | None = None
) -> WorkItem:
    items = resolver._collect_work_items([identity or _identity()], now_unix=NOW)
    assert len(items) == 1
    return items[0]


def _relative_windows(
    resolver: GoogleFindMyEIDResolver, item: WorkItem
) -> tuple[dict[str, Any], bool]:
    params = resolver._build_rotation_params()
    specs, invalid_hint = resolver._compute_relative_windows(
        item,
        now_unix=NOW,
        params=params,
        min_relative_window=params.min_relative_window,
        allow_unix_basis=True,
    )
    return {spec.time_basis: spec for spec in specs}, invalid_hint


def test_anchor_adds_windows_beside_the_pairing_date() -> None:
    """The learned clock is one more basis; the pairing date keeps its own."""
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    by_basis, invalid_hint = _relative_windows(resolver, _work_item(resolver))

    assert invalid_hint is False
    assert set(by_basis) == {"pair_date", CLOCK_ANCHOR_TIME_BASIS}
    anchor_spec = by_basis[CLOCK_ANCHOR_TIME_BASIS]
    assert anchor_spec.candidate_value == NOW - _anchor().epoch
    timestamps = [window.timestamp for window in anchor_spec.windows]
    assert _tracker_counter(NOW) in timestamps
    assert len(timestamps) == len(by_basis["pair_date"].windows)
    assert all(w.time_basis == CLOCK_ANCHOR_TIME_BASIS for w in anchor_spec.windows)


def test_no_anchor_means_no_anchor_windows() -> None:
    """A device without a learned clock is built exactly as before."""
    resolver = _new_resolver()

    item = _work_item(resolver)
    by_basis, invalid_hint = _relative_windows(resolver, item)

    assert item.clock_anchor_epoch is None
    assert invalid_hint is False
    assert set(by_basis) == {"pair_date"}


def test_basis_hint_without_an_anchor_is_invalid() -> None:
    """A lock that names the anchor basis after the anchor is gone is stale.

    The hint is reported as invalid, which makes the refresh forget it, and
    every remaining basis is built instead of none.
    """
    resolver = _new_resolver()
    resolver._known_timebases[REGISTRY_ID] = CLOCK_ANCHOR_TIME_BASIS

    item = _work_item(resolver)
    by_basis, invalid_hint = _relative_windows(resolver, item)

    assert item.basis_hint == CLOCK_ANCHOR_TIME_BASIS
    assert invalid_hint is True
    assert set(by_basis) == {"pair_date"}


def test_anchor_changes_the_build_signature() -> None:
    """Storing an anchor must not be swallowed by the refresh skip guard."""
    resolver = _new_resolver()
    params = resolver._build_rotation_params()
    before = resolver._build_signature(
        [_work_item(resolver)], now_unix=NOW, params=params
    )

    resolver._clock_anchors[REGISTRY_ID] = _anchor()
    after = resolver._build_signature(
        [_work_item(resolver)], now_unix=NOW, params=params
    )

    assert before != after


# ---------------------------------------------------------------------------
# When an anchor is dropped
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_anchor_survives_refreshes_without_its_key() -> None:
    """The candidate keys of a device may differ from one refresh to the next.

    The coordinator merges several sources that can disagree for a while,
    so a refresh may carry other keys of the device and not the one the
    anchor was learned under. The anchor builds no windows
    for those keys and is there again when its key comes back.
    """
    store = _Store()
    resolver = _new_resolver(anchor_store=store)
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    without = resolver._collect_work_items(
        [_identity(identity_key=OTHER_EIK)], now_unix=NOW
    )
    back = resolver._collect_work_items(
        [_identity(identity_key=OTHER_EIK), _identity()], now_unix=NOW
    )

    assert [item.clock_anchor_epoch for item in without] == [None]
    assert [item.clock_anchor_epoch for item in back] == [None, _anchor().epoch]
    assert resolver._clock_anchors == {REGISTRY_ID: _anchor()}
    assert resolver.hass.pending == []  # type: ignore[attr-defined]
    assert store.saves == 0


@pytest.mark.asyncio
async def test_anchor_survives_a_pairing_date_that_flips_and_flips_back() -> None:
    """An earlier or missing pairing date is no new provisioning.

    Sources that disagree for a while hand over an older date, then none,
    then the date the anchor was learned under again.
    """
    store = _Store()
    resolver = _new_resolver(anchor_store=store)
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    epochs = [
        _work_item(resolver, _identity(**fields)).clock_anchor_epoch
        for fields in (
            {"pair_date": PAIR_DATE - 30 * DAY},
            {"pair_date": None, "secrets_creation_date": PAIR_DATE},
            {"pair_date": PAIR_DATE},
            {"pair_date": PAIR_DATE - DAY},
        )
    ]

    assert epochs == [_anchor().epoch] * 4
    assert resolver._clock_anchors == {REGISTRY_ID: _anchor()}
    assert resolver.hass.pending == []  # type: ignore[attr-defined]
    assert store.saves == 0


@pytest.mark.asyncio
async def test_anchor_no_longer_applies_once_the_device_is_paired_again() -> None:
    """A pairing date after the sighting: provisioned again, the anchor is out.

    It stays all the same, unchanged in the store, as the place where the
    next search starts: a clock may keep counting across a new provisioning.
    A date that flips back to the old one finds it again.
    """
    store = _Store([_anchor().to_dict()])
    resolver = _new_resolver(anchor_store=store)
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    item = _work_item(resolver, _identity(pair_date=_anchor().learned_at + DAY))
    assert item.clock_anchor_epoch is None
    assert set(resolver._clock_anchors) == {REGISTRY_ID}
    centres = resolver._anchor_search_centres(NOW + DAY, 100)
    assert [centre.counter for centre in centres] == [NOW + DAY - _anchor().epoch]

    back = _work_item(resolver, _identity())
    assert back.clock_anchor_epoch == _anchor().epoch
    await resolver.hass.drain()  # type: ignore[attr-defined]
    assert store.saves == 0


@pytest.mark.asyncio
async def test_a_later_pairing_date_before_the_sighting_keeps_the_anchor(
    at: Any,
) -> None:
    """A provisioning before the sighting is part of the clock seen there.

    The anchor was learned while the coordinator still handed over an older
    pairing date; the next refresh reports a later one that still lies
    before the sighting, as a substitute date can.
    """
    store = _Store([_anchor(pair_date=PAIR_DATE - 30 * DAY).to_dict()])
    resolver = _new_resolver(anchor_store=store, identities=[_identity()])
    await resolver._async_load_clock_anchors()
    await resolver.async_refresh(wait=True)

    assert REGISTRY_ID in resolver._clock_anchors
    assert _hear(resolver, _tracker_eid(NOW)) is not None


@pytest.mark.asyncio
async def test_anchor_without_a_pairing_date_stops_applying_after_a_later_one() -> None:
    """Learned without a pairing date: one after the sighting means paired again."""
    store = _Store()
    resolver = _new_resolver(anchor_store=store)
    resolver._clock_anchors[REGISTRY_ID] = _anchor(pair_date=None)

    kept = _work_item(resolver, _identity(pair_date=PAIR_DATE))
    assert kept.clock_anchor_epoch == _anchor().epoch

    later = _work_item(resolver, _identity(pair_date=_anchor().learned_at + DAY))

    assert later.clock_anchor_epoch is None
    assert set(resolver._clock_anchors) == {REGISTRY_ID}
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    ("anchor_pair_date", "reported", "applies"),
    [
        # Paired between the sighting and the search: the date it was
        # learned under is part of the clock seen.
        (NOW + 600, NOW + 600, True),
        (NOW + 600, NOW + 601, False),
        # Paired at the second of the sighting: no later provisioning.
        (PAIR_DATE, NOW, True),
        (PAIR_DATE, NOW + 1, False),
    ],
)
def test_a_later_pairing_is_counted_from_the_sighting_or_the_date_learned_under(
    anchor_pair_date: int, reported: int, applies: bool
) -> None:
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor(pair_date=anchor_pair_date)

    item = _work_item(resolver, _identity(pair_date=reported))

    assert (item.clock_anchor_epoch == _anchor().epoch) is applies


@pytest.mark.parametrize(
    ("stored_pair_date", "reported_pair_date"),
    [(PAIR_DATE, PAIR_DATE), (PAIR_DATE, None), (None, PAIR_DATE), (None, None)],
)
def test_anchor_is_kept_while_nothing_contradicts_it(
    stored_pair_date: int | None, reported_pair_date: int | None
) -> None:
    """Same key, and no two pairing dates that differ: the anchor stays."""
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor(pair_date=stored_pair_date)

    item = _work_item(
        resolver,
        _identity(pair_date=reported_pair_date, secrets_creation_date=PAIR_DATE),
    )

    assert item.clock_anchor_epoch == _anchor().epoch
    assert REGISTRY_ID in resolver._clock_anchors
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


def test_resetting_the_device_offset_keeps_the_anchor() -> None:
    """The coordinator resets offsets on every identity difference.

    That includes the first report after a restart, so the reset is no
    evidence of a new key; the fingerprint check on the next refresh is.
    """
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    resolver.reset_device_offset(REGISTRY_ID)

    assert resolver._clock_anchors == {REGISTRY_ID: _anchor()}


class _Registry:
    """Device registry double that knows a fixed set of device ids."""

    def __init__(self, known: set[str]) -> None:
        self._known = known

    def async_get(self, device_id: str) -> object | None:
        return object() if device_id in self._known else None


@pytest.mark.asyncio
async def test_anchor_of_a_removed_device_is_dropped_on_refresh(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A device the registry no longer knows is gone for good.

    So is its anchor, as no device of the refresh carries its key.
    """
    store = _Store()
    resolver = _new_resolver(anchor_store=store)
    resolver._clock_anchors[REGISTRY_ID] = _anchor()
    resolver._clock_anchors["reg-gone"] = _anchor(
        device_id="reg-gone", key_fingerprint=_anchor_fingerprint(OTHER_EIK)
    )
    monkeypatch.setattr(
        resolver_module.dr, "async_get", lambda _hass: _Registry({REGISTRY_ID})
    )

    await resolver.async_refresh(wait=True)

    assert set(resolver._clock_anchors) == {REGISTRY_ID}
    await resolver.hass.drain()  # type: ignore[attr-defined]
    assert store.payload == [_anchor().to_dict()]


@pytest.mark.asyncio
async def test_anchor_of_an_absent_device_is_kept(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missing from one refresh (entry unloaded, key not readable) is not gone."""
    resolver = _new_resolver(identities=[])
    resolver._clock_anchors[REGISTRY_ID] = _anchor()
    monkeypatch.setattr(
        resolver_module.dr, "async_get", lambda _hass: _Registry({REGISTRY_ID})
    )

    await resolver.async_refresh(wait=True)

    assert set(resolver._clock_anchors) == {REGISTRY_ID}
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_anchors_are_kept_when_the_registry_cannot_be_read(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No device registry to ask: nothing can be judged, nothing is dropped."""
    resolver = _new_resolver(identities=[])
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    def _no_registry(_hass: Any) -> Any:
        raise KeyError("device_registry")

    monkeypatch.setattr(resolver_module.dr, "async_get", _no_registry)

    await resolver.async_refresh(wait=True)

    assert set(resolver._clock_anchors) == {REGISTRY_ID}


@pytest.mark.asyncio
async def test_later_search_replaces_the_anchor(at: Any) -> None:
    """Another battery change: a new search finds the new clock and stores it."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None
    assert (await _recover(resolver, [_identity()]))["result"] == RESULT_MATCH
    first_epoch = resolver._clock_anchors[REGISTRY_ID].epoch

    # Ten days on the clock has fallen another two days behind.
    at(NOW + 10 * DAY)
    await resolver.async_refresh(wait=True)
    new_lag = LAG + 2 * DAY
    assert _hear(resolver, _tracker_eid(NOW + 10 * DAY, lag=new_lag)) is None

    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_MATCH
    assert report["resolvable_now"] is True
    second_epoch = resolver._clock_anchors[REGISTRY_ID].epoch
    assert second_epoch - first_epoch == pytest.approx(2 * DAY, abs=ROTATION_PERIOD)


# ---------------------------------------------------------------------------
# Further places to start: a hint and the stored anchors
# ---------------------------------------------------------------------------

# A clock that neither restarted nor kept counting: decades ahead of the
# pairing date, beyond any reach a search around the expectation has.
FAR_AHEAD = 20_000 * DAY
OTHER_REGISTRY_ID = "reg-other"


@pytest.mark.asyncio
async def test_a_counter_hint_finds_a_clock_no_reach_would_cover(at: Any) -> None:
    """The counter of an earlier match is where the next search starts."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    eid = _tracker_eid(NOW, lag=-FAR_AHEAD)
    assert _hear(resolver, eid) is None
    counter = _tracker_counter(NOW, lag=-FAR_AHEAD)

    without = await _recover(resolver, [_identity()])
    # The hint was read three hours ago; the clock has moved on since.
    hint = counter - 3 * 3600
    report = await _recover(resolver, [_identity()], counter_hint=hint)

    assert without["result"] == RESULT_NO_MATCH
    assert without["counter_hint"] is None
    assert report["result"] == RESULT_MATCH
    assert report["counter_hint"] == hint
    assert report["counter"] == counter
    assert report["centre_source"] == CENTRE_HINT
    assert report["direction"] == "ahead"
    assert report["anchor_stored"] is True
    assert report["resolvable_now"] is True
    assert [centre["source"] for centre in report["centres"]] == [
        CENTRE_HINT,
        CENTRE_EXPECTED,
    ]
    assert report["centres"][0]["counter"] == _aligned(hint)
    # A few windows around each centre, not the reach to either of them.
    assert report["counters_checked"] <= 4 * 11 + 2
    assert _hear(resolver, eid) is not None


@pytest.mark.asyncio
async def test_a_stored_anchor_is_where_the_next_tracker_is_looked_for(
    at: Any,
) -> None:
    """Two trackers on nearly the same far clock: the second needs no hint."""
    searched = _identity(
        registry_id=OTHER_REGISTRY_ID, canonical_id="can-other", identity_key=OTHER_EIK
    )
    resolver = _new_resolver(identities=[_identity(), searched])
    # The first tracker's clock was found an hour ago.
    first_counter = _tracker_counter(NOW - 3600, lag=-FAR_AHEAD)
    resolver._clock_anchors[REGISTRY_ID] = _anchor(
        epoch=anchor_epoch(NOW - 3600, first_counter),
        counter=first_counter,
        learned_at=NOW - 3600,
    )
    await resolver.async_refresh(wait=True)
    # The second runs half a day apart from the first, under its own key.
    apart = FAR_AHEAD + DAY // 2
    eid = _tracker_eid(NOW, lag=-apart, eik=OTHER_EIK)
    assert _hear(resolver, eid) is None
    report = await _recover(resolver, [searched])

    assert report["result"] == RESULT_MATCH
    assert report["centre_source"] == CENTRE_ANCHOR
    assert report["counter"] == _tracker_counter(NOW, lag=-apart)
    assert report["counter_hint"] is None
    anchor_centre = report["centres"][0]
    assert anchor_centre["source"] == CENTRE_ANCHOR
    # The stored clock carried forward by the hour that passed since.
    assert anchor_centre["counter"] == pytest.approx(
        _tracker_counter(NOW, lag=-FAR_AHEAD), abs=ROTATION_PERIOD
    )
    assert set(resolver._clock_anchors) == {REGISTRY_ID, OTHER_REGISTRY_ID}


@pytest.mark.asyncio
async def test_an_anchor_out_of_reach_costs_a_bounded_search(at: Any) -> None:
    """A far anchor adds its own stretch, not everything up to it."""
    resolver = _new_resolver()
    counter = _tracker_counter(NOW, lag=-FAR_AHEAD)
    resolver._clock_anchors[OTHER_REGISTRY_ID] = _anchor(
        device_id=OTHER_REGISTRY_ID,
        epoch=anchor_epoch(NOW, counter),
        counter=counter,
    )
    resolver._unresolved_eids.note(_tracker_eid(NOW, eik=OTHER_EIK), float(NOW))

    report = await _recover(resolver, [_identity()])

    assert report["result"] == RESULT_NO_MATCH
    expected = _aligned(NOW - PAIR_DATE)
    around_expectation = (_aligned(NOW - PAIR_DATE + DAY)) // ROTATION_PERIOD + 1
    around_anchor = 2 * (DAY // ROTATION_PERIOD) + 1
    assert report["counters_checked"] == pytest.approx(
        around_expectation + around_anchor, abs=2
    )
    assert report["search_centre"] == expected
    by_source = {centre["source"]: centre for centre in report["centres"]}
    assert by_source[CENTRE_EXPECTED]["searched_lowest"] == 0
    assert by_source[CENTRE_ANCHOR]["searched_highest"] - by_source[CENTRE_ANCHOR][
        "searched_lowest"
    ] == pytest.approx(2 * DAY, abs=2 * ROTATION_PERIOD)


def test_the_newest_anchors_become_centres_and_only_usable_ones(at: Any) -> None:
    resolver = _new_resolver()
    for index in range(CLOCK_RECOVERY_MAX_ANCHOR_CENTRES + 3):
        resolver._clock_anchors[f"reg-{index}"] = _anchor(
            device_id=f"reg-{index}",
            epoch=NOW - 1_000_000 * (index + 1),
            learned_at=NOW - 100 * index,
        )
    # A clock that would have left the 32-bit counter, and one not yet at 0.
    resolver._clock_anchors["reg-wrapped"] = _anchor(
        device_id="reg-wrapped", epoch=NOW - 2**32 - 5, learned_at=NOW + 1
    )
    resolver._clock_anchors["reg-future"] = _anchor(
        device_id="reg-future", epoch=NOW + 5, learned_at=NOW + 2
    )

    centres = resolver._anchor_search_centres(float(NOW), 7 * DAY)

    # The two unusable ones are the newest, so they take two of the places.
    assert [centre.counter for centre in centres] == [
        1_000_000 * (index + 1)
        for index in range(CLOCK_RECOVERY_MAX_ANCHOR_CENTRES - 2)
    ]
    assert {centre.source for centre in centres} == {CENTRE_ANCHOR}
    assert {centre.reach for centre in centres} == {7 * DAY}


@pytest.mark.asyncio
async def test_hint_and_anchors_reach_the_search_with_the_reach_of_the_call(
    at: Any,
) -> None:
    resolver = _new_resolver()
    resolver._clock_anchors[OTHER_REGISTRY_ID] = _anchor(
        device_id=OTHER_REGISTRY_ID, epoch=NOW - 5_000_000
    )
    resolver._unresolved_eids.note(_tracker_eid(NOW, eik=OTHER_EIK), float(NOW))
    seen: dict[str, Any] = {}

    async def _recording_job(target: Any, *args: Any) -> Any:
        seen.update(target.keywords)
        target.keywords["stop"].set()
        return target(*args)

    resolver.hass.async_add_executor_job = _recording_job  # type: ignore[method-assign]

    await _recover(resolver, [_identity()], ahead_days=30, counter_hint=123_456_789)

    assert seen["centre"] == NOW - PAIR_DATE
    assert seen["upper"] == NOW - PAIR_DATE + 30 * DAY
    assert [
        (centre.source, centre.counter, centre.reach)
        for centre in seen["extra_centres"]
    ] == [
        (CENTRE_HINT, 123_456_789, 30 * DAY),
        (CENTRE_ANCHOR, 5_000_000, 30 * DAY),
    ]


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_anchors_load_from_storage_and_skip_unusable_records() -> None:
    """Good records are loaded; a damaged one costs only itself."""
    good = _anchor()
    other = _anchor(device_id="reg-other", pair_date=None)
    store = _Store(
        [good.to_dict(), {"device_id": "reg-bad"}, "junk", None, other.to_dict()]
    )
    resolver = _new_resolver(anchor_store=store)

    await resolver._async_load_clock_anchors()

    assert resolver._clock_anchors == {REGISTRY_ID: good, "reg-other": other}


@pytest.mark.parametrize("payload", [None, {}, "anchors", 7])
@pytest.mark.asyncio
async def test_missing_or_foreign_anchor_file_loads_as_empty(payload: Any) -> None:
    """No file yet, or one of another shape: start without anchors."""
    resolver = _new_resolver(anchor_store=_Store(payload))

    await resolver._async_load_clock_anchors()

    assert resolver._clock_anchors == {}


@pytest.mark.parametrize("locks", [None, []])
@pytest.mark.asyncio
async def test_anchors_load_when_no_lock_is_stored(at: Any, locks: Any) -> None:
    """The load task reads the anchors also when the lock file holds nothing.

    An anchor outlives the lock of its device: a tracker that was out of
    range until its lock lapsed is found after a restart by its anchor alone.
    """
    resolver = _new_resolver(anchor_store=_Store([_anchor().to_dict()]))
    resolver._store = _Store(locks)  # type: ignore[assignment]

    await resolver._async_load_locks()
    await resolver.async_refresh(wait=True)

    assert resolver._clock_anchors == {REGISTRY_ID: _anchor()}
    match = _hear(resolver, _tracker_eid(NOW))
    assert match is not None
    assert match.device_id == REGISTRY_ID


@pytest.mark.asyncio
async def test_stored_locks_and_anchors_load_together() -> None:
    """A lock file with a lock and an anchor file: the load task reads both."""
    lock = EIDGenerationLock(
        device_id=REGISTRY_ID,
        canonical_id="can-pop",
        variant=LEGACY.value,
        advertisement_reversed=False,
        eid_length=20,
        rotation_timestamp=_tracker_counter(NOW),
        time_basis=CLOCK_ANCHOR_TIME_BASIS,
        created_at=NOW,
        last_seen_at=NOW,
    )
    resolver = _new_resolver(anchor_store=_Store([_anchor().to_dict()]))
    resolver._store = _Store([lock.to_dict()])  # type: ignore[assignment]

    await resolver._async_load_locks()

    assert resolver._locks[REGISTRY_ID].to_dict() == lock.to_dict()
    assert resolver._clock_anchors == {REGISTRY_ID: _anchor()}


@pytest.mark.asyncio
async def test_stored_anchor_holds_a_fingerprint_not_the_key(at: Any) -> None:
    """The anchor file must not become a second place the key is kept."""
    store = _Store()
    resolver = _new_resolver(anchor_store=store)
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None
    await _recover(resolver, [_identity()])
    await resolver.hass.drain()  # type: ignore[attr-defined]

    assert store.payload == [resolver._clock_anchors[REGISTRY_ID].to_dict()]
    stored = repr(store.payload)
    assert EIK.hex() not in stored
    assert _tracker_eid(NOW).hex() not in stored
    assert store.payload[0]["key_fingerprint"] == _anchor_fingerprint(EIK)
    assert len(store.payload[0]["key_fingerprint"]) == 32
    assert store.payload[0]["key_fingerprint"] not in EIK.hex()


def test_resolver_without_an_anchor_store_schedules_nothing() -> None:
    """Test doubles built without a store must not fail on a drop."""
    resolver = _new_resolver()
    del resolver._anchor_store
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    assert resolver._drop_clock_anchor(REGISTRY_ID, reason="test") is True

    assert resolver._clock_anchors == {}
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_resolver_without_an_anchor_store_loads_no_anchors() -> None:
    """Test doubles built without a store load nothing and do not fail."""
    resolver = _new_resolver()
    del resolver._anchor_store

    await resolver._async_load_clock_anchors()

    assert resolver._clock_anchors == {}


@pytest.mark.asyncio
async def test_dropping_an_anchor_that_is_not_there_writes_nothing() -> None:
    """Nothing to forget: ``False``, and the anchor file is left alone."""
    store = _Store([_anchor().to_dict()])
    resolver = _new_resolver(anchor_store=store)

    assert resolver._drop_clock_anchor(REGISTRY_ID, reason="test") is False

    await resolver.hass.drain()  # type: ignore[attr-defined]
    assert store.saves == 0


# --- a tracker shared between accounts -------------------------------------


def _shared() -> DeviceIdentity:
    """The same tracker as seen by a second account: own device, same key."""
    return _identity(registry_id="reg-b", config_entry_id="entry-b")


@pytest.mark.asyncio
async def test_a_recovery_resolves_a_shared_tracker_for_every_account(
    at: Any,
) -> None:
    """One tracker runs one clock: the anchor of one account serves the other.

    Both accounts held a lock on the old clock; the recovery clears both, or
    the second account's basis hint would keep the anchor windows out of its
    build.
    """
    resolver = _new_resolver(identities=[_identity(), _shared()])
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    assert {m.device_id for m in resolver.resolve_eid_all(on_time)} == {
        REGISTRY_ID,
        "reg-b",
    }
    assert {"reg-b", REGISTRY_ID} <= set(resolver._known_timebases)

    shifted = _tracker_eid(NOW)
    assert resolver.resolve_eid_all(shifted) == []
    report = await _recover(resolver, [_identity()])
    assert report["result"] == RESULT_MATCH
    assert report["anchor_stored"] is True
    assert set(resolver._clock_anchors) == {REGISTRY_ID}
    assert "reg-b" not in resolver._known_timebases

    for step in (0, 1, 4):
        at(NOW + step * 1800)
        await resolver.async_refresh(wait=True)
        eid = _tracker_eid(NOW + step * 1800)
        assert {m.device_id for m in resolver.resolve_eid_all(eid)} == {
            REGISTRY_ID,
            "reg-b",
        }, step


def test_a_shared_anchor_needs_the_same_key_and_no_later_pairing() -> None:
    """Another device's anchor serves only its key, and is never dropped by it."""
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    shared = _work_item(resolver, _shared())
    other_key = _work_item(
        resolver, _identity(registry_id="reg-b", identity_key=OTHER_EIK)
    )
    paired_after = _work_item(
        resolver, _identity(registry_id="reg-b", pair_date=_anchor().learned_at + DAY)
    )

    assert shared.clock_anchor_epoch == _anchor().epoch
    assert other_key.clock_anchor_epoch is None
    assert paired_after.clock_anchor_epoch is None
    assert set(resolver._clock_anchors) == {REGISTRY_ID}
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    ("own_learned_at", "applies"),
    [
        pytest.param(NOW - DAY, "shared", id="the shared anchor is newer"),
        pytest.param(NOW + DAY, "own", id="the own anchor is newer"),
        pytest.param(NOW, "own", id="learned at the same second"),
    ],
)
def test_the_anchor_learned_last_under_the_key_applies(
    own_learned_at: int, applies: str
) -> None:
    """One tracker, one clock: the newest knowledge of it wins, whoever has it.

    A shared tracker whose clock moved again and was found through the other
    account would otherwise stay on the old clock for this one for good.
    """
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor()
    own = _anchor(
        device_id="reg-b", epoch=_anchor().epoch - 7 * DAY, learned_at=own_learned_at
    )
    resolver._clock_anchors["reg-b"] = own

    expected = own.epoch if applies == "own" else _anchor().epoch
    assert _work_item(resolver, _shared()).clock_anchor_epoch == expected


def test_a_stale_own_anchor_gives_way_to_a_shared_one() -> None:
    """Paired again after its own anchor: that one goes, a newer shared one serves."""
    resolver = _new_resolver()
    resolver._clock_anchors["reg-b"] = _anchor(
        device_id="reg-b", learned_at=NOW - 30 * DAY
    )
    resolver._clock_anchors[REGISTRY_ID] = _anchor()

    item = _work_item(
        resolver, _identity(registry_id="reg-b", pair_date=NOW - 10 * DAY)
    )

    assert item.clock_anchor_epoch == _anchor().epoch
    assert set(resolver._clock_anchors) == {"reg-b", REGISTRY_ID}


# --- What the automatic search reads ------------------------------------------


@pytest.mark.asyncio
async def test_the_automatic_search_reads_identities_targets_and_the_lock(
    at: Any,
) -> None:
    resolver = _new_resolver(
        identities=[
            _identity(),
            _identity(identity_key=OTHER_EIK),
            _identity(registry_id=OTHER_REGISTRY_ID, canonical_id="can-other"),
        ]
    )
    assert resolver.clock_search_identities() == {}
    await resolver.async_refresh(wait=True)

    grouped = resolver.clock_search_identities()
    assert {key: len(value) for key, value in grouped.items()} == {
        REGISTRY_ID: 2,
        OTHER_REGISTRY_ID: 1,
    }

    assert resolver.clock_search_target_count() == 0
    _hear(resolver, _tracker_eid(NOW, lag=-500 * DAY))
    assert resolver.clock_search_target_count() == 1
    # Without a signal strength it is no near target.
    assert resolver.clock_search_target_count(min_rssi=-70) == 0
    _hear(resolver, _tracker_eid(NOW, lag=-600 * DAY), rssi=-83)
    _hear(resolver, _tracker_eid(NOW, lag=-700 * DAY), rssi=-70)
    assert resolver.clock_search_target_count() == 3
    assert resolver.clock_search_target_count(min_rssi=-70) == 1
    # Too old to be a target: gone from the count as well.
    at(NOW + 46 * 60)
    assert resolver.clock_search_target_count() == 0

    assert resolver.clock_search_running is False
    async with resolver._clock_search_lock:
        assert resolver.clock_search_running is True


# --- Review round with Fable (2026-12-14) ------------------------------------


async def _shared_after_a_second_shift(at: Any) -> tuple[Any, bytes]:
    """A shared tracker recovered through one account, then through the other."""
    resolver = _new_resolver(identities=[_identity(), _shared()])
    await resolver.async_refresh(wait=True)
    _hear(resolver, _tracker_eid(NOW))
    first = await _recover(resolver, [_identity()])
    assert first["anchor_stored"] is True
    later = NOW + 10 * DAY
    at(later)
    await resolver.async_refresh(wait=True)
    # Another battery change: two more days behind.
    eid = _tracker_eid(later, lag=LAG + 2 * DAY)
    assert resolver.resolve_eid_all(eid) == []
    second = await _recover(resolver, [_shared()])
    assert second["anchor_stored"] is True
    return resolver, eid


@pytest.mark.asyncio
async def test_a_second_recovery_through_the_other_account_serves_both(
    at: Any,
) -> None:
    resolver, eid = await _shared_after_a_second_shift(at)

    assert {m.device_id for m in resolver.resolve_eid_all(eid)} == {
        REGISTRY_ID,
        "reg-b",
    }


@pytest.mark.asyncio
async def test_the_anchor_epoch_is_taken_at_the_sighting(at: Any) -> None:
    """The search starts 40 minutes after the sighting; the clock is the sighting's."""
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    _hear(resolver, _tracker_eid(NOW))
    at(NOW + 40 * 60)

    report = await _recover(resolver, [_identity()])

    assert report["anchor_stored"] is True
    anchor = resolver._clock_anchors[REGISTRY_ID]
    assert anchor.epoch == _anchor().epoch
    assert (anchor.learned_at, anchor.pair_date) == (NOW, PAIR_DATE)


@pytest.mark.asyncio
async def test_anchor_windows_wrap_at_the_end_of_the_counter(at: Any) -> None:
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor(
        epoch=NOW - (_aligned(FHNA_COUNTER_MASK) - ROTATION_PERIOD) - 512
    )
    # Six rotations later the tracker has wrapped to counter 4 * 1024.
    at(NOW + 6 * ROTATION_PERIOD)
    await resolver.async_refresh(wait=True)

    wrapped = generate_eid_variant(EIK, 4 * ROTATION_PERIOD, LEGACY)
    assert resolver.resolve_eid_all(wrapped)
    # The lock holds the wrapped counter, not one past the 32 bits.
    assert resolver._locks[REGISTRY_ID].rotation_timestamp == 4 * ROTATION_PERIOD


@pytest.mark.asyncio
async def test_a_recovery_clears_the_lock_of_a_device_with_the_key_as_text(
    at: Any,
) -> None:
    """The coordinator may hand a key over as a hex string; it is the same key."""
    as_text = _identity(
        registry_id="reg-b", config_entry_id="entry-b", identity_key=EIK.hex()
    )
    resolver = _new_resolver(identities=[_identity(), as_text])
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    resolver.resolve_eid_all(on_time)
    assert "reg-b" in resolver._known_timebases

    _hear(resolver, _tracker_eid(NOW))
    report = await _recover(resolver, [_identity()])

    assert report["anchor_stored"] is True
    assert "reg-b" not in resolver._known_timebases


@pytest.mark.asyncio
async def test_an_anchor_applied_without_its_file_says_so(
    at: Any, caplog: pytest.LogCaptureFixture
) -> None:
    resolver = _new_resolver()
    resolver._clock_anchor_store_unreadable = True
    await resolver.async_refresh(wait=True)
    _hear(resolver, _tracker_eid(NOW))

    with caplog.at_level(logging.WARNING, logger=resolver_module.__name__):
        report = await _recover(resolver, [_identity()])

    assert report["anchor_stored"] is True
    assert "until the next restart" in caplog.text
    assert REGISTRY_ID in caplog.text


@pytest.mark.asyncio
async def test_the_anchor_file_goes_with_the_last_config_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    removed: list[str] = []

    class _RemovableStore(_Store):
        def __init__(self, _hass: Any, _version: int, key: str) -> None:
            super().__init__()
            self.key = key

        async def async_remove(self) -> None:
            removed.append(self.key)

    monkeypatch.setattr(resolver_module, "Store", _RemovableStore)
    await resolver_module.async_remove_clock_anchors(object())  # type: ignore[arg-type]
    assert removed == [resolver_module.ANCHOR_STORAGE_KEY]

    class _BrokenStore(_RemovableStore):
        async def async_remove(self) -> None:
            raise OSError("read-only")

    monkeypatch.setattr(resolver_module, "Store", _BrokenStore)
    await resolver_module.async_remove_clock_anchors(object())  # type: ignore[arg-type]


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
async def test_the_removal_of_an_entry_keeps_the_anchors_for_remaining_entries(
    monkeypatch: pytest.MonkeyPatch,
    issue_registry_capture: Any,
    other_source: str | None,
    other_disabled: str | None,
    removed: bool,
) -> None:
    """An ignored entry of the domain holds no devices and does not count."""
    import custom_components.googlefindmy as integration  # noqa: PLC0415
    from custom_components.googlefindmy.const import DOMAIN  # noqa: PLC0415
    from tests.helpers.config_entries_stub import make_config_entry  # noqa: PLC0415

    calls: list[Any] = []

    async def _remove(hass: Any) -> None:
        calls.append(hass)

    async def _no_fcm_release(_hass: Any, _entry: Any = None) -> None:
        return None

    monkeypatch.setattr(integration, "async_remove_clock_anchors", _remove)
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


# --- Review round with Opus (2026-12-14) ------------------------------------


@pytest.mark.asyncio
async def test_removing_the_learning_account_keeps_the_shared_clock(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    resolver = _new_resolver(identities=[_identity(), _shared()])
    await resolver.async_refresh(wait=True)
    _hear(resolver, _tracker_eid(NOW))
    report = await _recover(resolver, [_identity()])
    assert report["anchor_stored"] is True

    # The account that learned the clock is removed; the other one stays.
    resolver.identities = [_shared()]
    monkeypatch.setattr(
        resolver_module.dr, "async_get", lambda _hass: _Registry({"reg-b"})
    )
    later = NOW + 3 * 3600
    at(later)
    await resolver.async_refresh(wait=True)

    assert REGISTRY_ID in resolver._clock_anchors
    matched = {m.device_id for m in resolver.resolve_eid_all(_tracker_eid(later))}
    assert matched == {"reg-b"}


@pytest.mark.asyncio
async def test_a_rebuilt_registry_keeps_the_recovered_clock(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # ``rebuild_registry`` gives the tracker a new device id, same key.
    resolver = _new_resolver(identities=[_identity(registry_id="reg-new")])
    resolver._clock_anchors[REGISTRY_ID] = _anchor()
    monkeypatch.setattr(
        resolver_module.dr, "async_get", lambda _hass: _Registry({"reg-new"})
    )

    await resolver.async_refresh(wait=True)

    assert resolver._anchor_search_centres(float(NOW), 0)
    matched = {m.device_id for m in resolver.resolve_eid_all(_tracker_eid(NOW))}
    assert matched == {"reg-new"}


@pytest.mark.asyncio
async def test_an_anchor_goes_once_no_device_carries_its_key(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The device left the registry, and the device left carries another key.
    resolver = _new_resolver(
        identities=[_identity(registry_id="reg-new", identity_key=OTHER_EIK)]
    )
    resolver._clock_anchors[REGISTRY_ID] = _anchor()
    monkeypatch.setattr(
        resolver_module.dr, "async_get", lambda _hass: _Registry({"reg-new"})
    )

    await resolver.async_refresh(wait=True)

    assert REGISTRY_ID not in resolver._clock_anchors


class _Bus:
    """Event bus double: records the stop listener; a test fires it."""

    def __init__(self) -> None:
        self.listened: list[str] = []
        self.listeners: list[Any] = []
        self.removed = 0

    def async_listen_once(self, event_type: str, listener: Any) -> Any:
        self.listened.append(event_type)
        self.listeners.append(listener)

        def _remove() -> None:
            self.removed += 1

        return _remove


@pytest.mark.asyncio
async def test_home_assistant_stopping_ends_a_running_search(at: Any) -> None:
    resolver = _new_resolver()
    bus = _Bus()
    resolver.hass.bus = bus  # type: ignore[attr-defined]
    await resolver.async_refresh(wait=True)
    _hear(resolver, _tracker_eid(NOW))
    seen: dict[str, Any] = {}

    async def _stop_fires_while_running(target: Any, *args: Any) -> Any:
        for listener in bus.listeners:
            listener(object())
        seen["stop"] = target.keywords["stop"]
        return target(*args)

    resolver.hass.async_add_executor_job = _stop_fires_while_running  # type: ignore[method-assign]
    report = await _recover(resolver, [_identity()])

    assert seen["stop"].is_set()
    assert report["result"] == RESULT_CANCELLED
    assert bus.listened == [resolver_module.EVENT_HOMEASSISTANT_STOP]
    # A listener that fired is gone already; it is not removed twice.
    assert bus.removed == 0
    assert REGISTRY_ID not in resolver._clock_anchors


@pytest.mark.asyncio
async def test_a_search_that_ends_removes_its_stop_listener(at: Any) -> None:
    resolver = _new_resolver()
    bus = _Bus()
    resolver.hass.bus = bus  # type: ignore[attr-defined]
    await resolver.async_refresh(wait=True)
    _hear(resolver, _tracker_eid(NOW))

    report = await _recover(resolver, [_identity()])

    assert report["anchor_stored"] is True
    assert (bus.listened, bus.removed) == (
        [resolver_module.EVENT_HOMEASSISTANT_STOP],
        1,
    )


@pytest.mark.asyncio
async def test_the_cleared_lock_is_written(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    on_time = generate_eid_variant(EIK, _aligned(NOW - PAIR_DATE), LEGACY)
    resolver.resolve_eid_all(on_time)
    assert REGISTRY_ID in resolver._locks
    saves: list[None] = []
    monkeypatch.setattr(resolver, "_schedule_lock_save", lambda: saves.append(None))

    _hear(resolver, _tracker_eid(NOW))
    report = await _recover(resolver, [_identity()])

    assert report["anchor_stored"] is True
    assert saves


# ---------------------------------------------------------------------------
# Review of the whole pull request (R-1, R-3, R-4)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("signal", ["resolver_stop", "home_assistant_stop"])
@pytest.mark.asyncio
async def test_a_stop_ends_the_wait_at_once(
    at: Any, signal: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop during ``listen_seconds`` returns the call, not only skips the search.

    A call from an automation is a task Home Assistant waits for at shutdown;
    a wait of up to ten minutes that runs on after the stop would hold it.
    The wait is real here, only shortened by a smaller step.
    """
    monkeypatch.setattr(
        resolver_module, "CLOCK_RECOVERY_LISTEN_STEP_S", 0.01, raising=False
    )
    resolver = _new_resolver()
    bus = _Bus()
    resolver.hass.bus = bus  # type: ignore[attr-defined]
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _tracker_eid(NOW)) is None
    loop = asyncio.get_running_loop()
    # Fire once the call listens, not after a fixed delay: under load the
    # call may not have registered its stop listener yet.
    listening = asyncio.Event()
    listen = resolver._async_listen

    async def _spy(stop: Any, seconds: float) -> None:
        listening.set()
        await listen(stop, seconds)

    monkeypatch.setattr(resolver, "_async_listen", _spy)
    call = asyncio.ensure_future(_recover(resolver, [_identity()], listen_seconds=600))
    try:
        await asyncio.wait_for(listening.wait(), timeout=5)
        assert bus.listeners
        if signal == "resolver_stop":
            resolver.stop()
        else:
            for listener in bus.listeners:
                listener(object())
        started = loop.time()
        report = await asyncio.wait_for(call, timeout=5)
    finally:
        # A failure above must not leave the ten-minute call running.
        call.cancel()

    assert report == {"result": RESULT_CANCELLED}
    assert loop.time() - started < 2
    assert resolver._clock_search_stop is None


class _FailingLockStore(_Store):
    async def async_load(self) -> Any:
        raise RuntimeError("unsupported storage version")


def _other_anchor() -> ClockAnchor:
    return _anchor(
        device_id="reg-other", key_fingerprint=_anchor_fingerprint(OTHER_EIK)
    )


def _with_other_tracker() -> list[DeviceIdentity]:
    """This tracker and a second one whose anchor is stored; the refresh keeps it."""
    return [
        _identity(),
        _identity(
            registry_id="reg-other",
            config_entry_id="entry-other",
            identity_key=OTHER_EIK,
        ),
    ]


@pytest.mark.asyncio
async def test_a_lock_file_that_fails_to_load_keeps_the_anchors(at: Any) -> None:
    """The anchors have a file of their own; a broken lock file must not cost them.

    Without them in memory the next match would write an anchor file that
    holds this match alone.
    """
    anchor_store = _Store([_other_anchor().to_dict()])
    resolver = _new_resolver(
        identities=_with_other_tracker(), anchor_store=anchor_store
    )
    resolver._store = _FailingLockStore()  # type: ignore[assignment]

    with pytest.raises(RuntimeError):
        await resolver._async_load_locks()
    assert "reg-other" in resolver._clock_anchors

    await resolver.async_refresh(wait=True)
    _hear(resolver, _tracker_eid(NOW))
    report = await _recover(resolver, [_identity()])
    await resolver.hass.drain()  # type: ignore[attr-defined]

    assert report["anchor_stored"] is True
    assert {entry["device_id"] for entry in anchor_store.payload} == {
        REGISTRY_ID,
        "reg-other",
    }


@pytest.mark.asyncio
async def test_a_recovery_waits_for_the_stored_anchors(at: Any) -> None:
    """A match saved while the anchors still load replaces the file with itself.

    The save writes what is in memory, which is the match alone until the
    load has run; the anchors stored for other trackers would be gone.
    """
    release = asyncio.Event()

    class _SlowStore(_Store):
        async def async_load(self) -> Any:
            await release.wait()
            return self.payload

    anchor_store = _SlowStore([_other_anchor().to_dict()])
    resolver = _new_resolver(
        identities=_with_other_tracker(), anchor_store=anchor_store
    )
    await resolver.async_refresh(wait=True)
    _hear(resolver, _tracker_eid(NOW))
    loop = asyncio.get_running_loop()
    load_task = loop.create_task(resolver._async_load_clock_anchors())
    resolver._load_task = load_task
    loop.call_later(0.05, release.set)

    report = await asyncio.wait_for(_recover(resolver, [_identity()]), timeout=5)
    await load_task
    await resolver.hass.drain()  # type: ignore[attr-defined]

    assert report["anchor_stored"] is True
    assert set(resolver._clock_anchors) == {REGISTRY_ID, "reg-other"}
    assert {entry["device_id"] for entry in anchor_store.payload} == {
        REGISTRY_ID,
        "reg-other",
    }


@pytest.mark.parametrize(
    ("counter", "known_offset"),
    [
        # Just after zero, measured a little behind: the sum is negative.
        (100, -2 * ROTATION_PERIOD),
        # The sum is exactly zero, a valid counter.
        (2 * ROTATION_PERIOD, -2 * ROTATION_PERIOD),
        # Past the end and divisible by 1000: no milliseconds.
        (FHNA_COUNTER_MASK + 1 + 704 - 2 * ROTATION_PERIOD, 2 * ROTATION_PERIOD),
        # Past the end otherwise: wrapped, not left above 32 bits.
        (FHNA_COUNTER_MASK - 100, 2 * ROTATION_PERIOD),
    ],
)
def test_anchor_windows_with_a_measured_offset_wrap_at_both_ends(
    counter: int, known_offset: int
) -> None:
    """Counter plus offset is taken modulo 2^32, and so is every window.

    The tracker's counter wraps, so the windows around a learned clock are
    ``(aligned((counter + offset) mod 2^32) + j * 1024) mod 2^32``. Verified
    for all integers (Wolfram and Z3, pull request review R-4): masking
    after the offset equals masking once; aligning commutes with the modulus
    because 1024 divides 2^32; the windows stay distinct while
    (2w + 1) * 1024 <= 2^32.
    """
    modulus = FHNA_COUNTER_MASK + 1
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor(epoch=NOW - counter)
    resolver._known_offsets[(REGISTRY_ID, CLOCK_ANCHOR_TIME_BASIS)] = known_offset

    by_basis, _invalid_hint = _relative_windows(resolver, _work_item(resolver))

    centre = _aligned((counter + known_offset) % modulus)
    spec = by_basis[CLOCK_ANCHOR_TIME_BASIS]
    timestamps = [window.timestamp for window in spec.windows]
    assert sorted(timestamps) == sorted(
        (centre + step * ROTATION_PERIOD) % modulus for step in range(-3, 4)
    )
    assert spec.candidate_value == (counter + known_offset) % modulus


def test_pairing_date_windows_below_zero_are_still_dropped() -> None:
    """Only the learned clock wraps; a reported date keeps its lower bound.

    A tracker paired 25 minutes ago has counter 1500: the windows below zero
    belong to no counter it ever sent and are dropped, not wrapped to the
    end of the 32-bit range.
    """
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor()
    item = _work_item(resolver, _identity(pair_date=NOW - 1500))

    by_basis, _invalid_hint = _relative_windows(resolver, item)
    far_from_zero, _hint = _relative_windows(resolver, _work_item(resolver))

    timestamps = [window.timestamp for window in by_basis["pair_date"].windows]
    assert timestamps
    # Some windows fell below zero and were dropped, none came back wrapped.
    assert len(timestamps) < len(far_from_zero["pair_date"].windows)
    assert all(0 <= ts < FHNA_COUNTER_MASK // 2 for ts in timestamps)


# --- Review round of the maintainer (2026-12-19) ------------------------------


@pytest.mark.asyncio
async def test_the_target_count_leaves_out_what_was_heard_before_a_time(
    at: Any,
) -> None:
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    at(NOW - 120)
    _hear(resolver, _tracker_eid(NOW, lag=-500 * DAY), rssi=-60)
    at(NOW)
    _hear(resolver, _tracker_eid(NOW, lag=-600 * DAY), rssi=-60)

    assert resolver.clock_search_target_count(-70) == 2
    assert resolver.clock_search_target_count(-70, heard_since=NOW - 120) == 2
    assert resolver.clock_search_target_count(-70, heard_since=NOW - 119) == 1
    assert resolver.clock_search_target_count(heard_since=NOW + 1) == 0


@pytest.mark.asyncio
async def test_a_search_since_a_time_compares_only_what_was_heard_since(
    at: Any,
) -> None:
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    at(NOW - 300)
    _hear(resolver, _tracker_eid(NOW - 300))
    at(NOW)

    report = await _recover(resolver, [_identity()], heard_since=NOW - 299)
    assert report["result"] == RESULT_NO_TARGETS
    assert (report["targets"], report["heard_total"]) == (0, 1)
    assert report["heard_since"] == NOW - 299

    report = await _recover(resolver, [_identity()], heard_since=NOW - 300)
    assert report["result"] == RESULT_MATCH


@pytest.mark.asyncio
async def test_a_search_without_a_time_does_not_report_one(at: Any) -> None:
    resolver = _new_resolver()
    await resolver.async_refresh(wait=True)
    report = await _recover(resolver, [_identity()])
    assert "heard_since" not in report


@pytest.mark.parametrize("holder", [REGISTRY_ID, "reg-b"], ids=["own", "shared"])
def test_a_fallback_date_after_the_sighting_keeps_the_anchor(holder: str) -> None:
    """A substitute date is no provisioning (``pair_date_is_fallback``).

    The coordinator puts the anchor date of the device's secrets in place of
    a missing pairing date. That date can change without the tracker being
    provisioned again, so it does not take the anchor out; a reported date
    after the sighting still does.
    """
    resolver = _new_resolver()
    resolver._clock_anchors[holder] = _anchor(device_id=holder)
    later = _anchor().learned_at + DAY

    fallback = _work_item(
        resolver, _identity(pair_date=later, pair_date_is_fallback=True)
    )
    reported = _work_item(resolver, _identity(pair_date=later))

    assert fallback.clock_anchor_epoch == _anchor().epoch
    assert reported.clock_anchor_epoch is None
    assert set(resolver._clock_anchors) == {holder}
    assert resolver.hass.pending == []  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_a_new_secrets_date_does_not_lose_a_recovered_tracker(
    at: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """From the coordinator's identities to the match, across a restart.

    The device reports no pairing date, so the coordinator puts the date of its
    secrets in place. After the recovery that date moves past the sighting; the
    tracker itself is unchanged and must still be matched.
    """
    with monkeypatch.context() as patcher:
        before = _coordinator_identities(
            patcher, identity_key=EIK, secrets_creation_date=PAIR_DATE
        )
        after = _coordinator_identities(
            patcher, identity_key=EIK, secrets_creation_date=NOW + DAY
        )
    assert [(i.pair_date, i.pair_date_is_fallback) for i in after] == [
        (NOW + DAY, True)
    ]
    store = _Store()
    first = _new_resolver(identities=before, anchor_store=store)
    await first.async_refresh(wait=True)
    assert _hear(first, _tracker_eid(NOW)) is None
    report = await _recover(first, before)
    assert report["result"] == RESULT_MATCH
    await first.hass.drain()  # type: ignore[attr-defined]
    first.stop()

    at(NOW + 5 * DAY)
    second = _new_resolver(identities=after, anchor_store=store)
    await second._async_load_clock_anchors()
    await second.async_refresh(wait=True)

    match = _hear(second, _tracker_eid(NOW + 5 * DAY))

    assert match is not None
    assert match.device_id == after[0].registry_id
    assert second._locks[match.device_id].time_basis == CLOCK_ANCHOR_TIME_BASIS


# --- a restarted clock behind a lock on the learned one ----------------------


@pytest.mark.asyncio
async def test_a_substitute_date_is_not_stored_as_pairing_date(at: Any) -> None:
    """A provisioning reported after the sighting ends the anchor.

    The substitute date in force at the search lies after the sighting; stored
    as a pairing date it would hide a provisioning reported between the two.
    """
    resolver = _new_resolver(identities=[_identity(pair_date_is_fallback=True)])
    await resolver.async_refresh(wait=True)
    _hear(resolver, generate_eid_variant(EIK, _aligned(2 * DAY), LEGACY))
    at(NOW + 600)
    substitute = _identity(pair_date=NOW + 400, pair_date_is_fallback=True)
    report = await _recover(resolver, [substitute], ahead_days=3)
    assert report["result"] == RESULT_MATCH
    anchor = resolver._clock_anchors[REGISTRY_ID]
    assert anchor.pair_date is None

    reported = _work_item(resolver, _identity(pair_date=anchor.learned_at + 200))

    assert reported.clock_anchor_epoch is None


async def _locked_on_the_learned_clock(*identities: DeviceIdentity) -> _Resolver:
    """Return a resolver whose devices hold a lock on the recovered clock."""
    resolver = _new_resolver(identities=list(identities))
    resolver._clock_anchors[REGISTRY_ID] = _anchor(pair_date=None)
    await resolver.async_refresh(wait=True)
    matches = resolver.resolve_eid_all(_tracker_eid(NOW))
    assert {m.device_id for m in matches} == {i.registry_id for i in identities}
    assert {lock.time_basis for lock in resolver._locks.values()} == {
        CLOCK_ANCHOR_TIME_BASIS
    }
    return resolver


def _restarted_eid(at_time: int, zero: int) -> bytes:
    """The EID at ``at_time`` of a clock that started anew at ``zero``."""
    return generate_eid_variant(EIK, _aligned(at_time - zero), LEGACY)


@pytest.mark.parametrize("is_fallback", [True, False], ids=["substitute", "reported"])
@pytest.mark.parametrize("lead", [0, 1200, 4800, -1800])
@pytest.mark.asyncio
async def test_a_restarted_clock_is_followed_at_the_next_sighting(
    at: Any, lead: int, is_fallback: bool
) -> None:
    """A provisioning under the same key does not wait for the lock to expire.

    The clock starts ``lead`` seconds before the date. The first sighting
    replaces the anchor, so that every later one matches too, and a second
    provisioning is followed just as fast.
    """
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    now = NOW
    for _ in range(2):
        date = now + 2000
        zero = date - lead
        resolver.identities = [
            _identity(pair_date=date, pair_date_is_fallback=is_fallback)
        ]
        now = max(date, zero) + 60
        at(now)
        await resolver.async_refresh(wait=True)

        assert _hear(resolver, _restarted_eid(now, zero)) is not None

        anchor = resolver._clock_anchors[REGISTRY_ID]
        assert abs(anchor.epoch - zero) <= ROTATION_PERIOD
        assert anchor.pair_date == (None if is_fallback else date)
        lock = resolver._locks[REGISTRY_ID]
        assert lock.time_basis == CLOCK_ANCHOR_TIME_BASIS
        assert lock.drift_offset == 0
        for _step in range(8):
            now += 1000
            at(now)
            await resolver.async_refresh(wait=True)
            assert _hear(resolver, _restarted_eid(now, zero)) is not None


@pytest.mark.asyncio
async def test_a_tracker_that_did_not_restart_keeps_its_clock(at: Any) -> None:
    """A substitute date alone changes nothing, and its windows end by themselves."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    before = resolver._clock_anchors[REGISTRY_ID]
    lock = resolver._locks[REGISTRY_ID]
    date = NOW + 2000
    changed = _identity(pair_date=date, pair_date_is_fallback=True)
    resolver.identities = [changed]
    searched = []
    for now in range(date + 60, date + 9000, 1000):
        at(now)
        searched.append(_work_item(resolver, changed).search_substitute_date)
        await resolver.async_refresh(wait=True)
        assert _hear(resolver, _tracker_eid(now)) is not None

    # The sighting before the build counts: the first one past the reach of the
    # date (5120 s) is that of the seventh build.
    assert searched == [True] * 7 + [False] * 2
    # A reported date ends the anchor itself or lies before its sighting.
    reported = _identity(pair_date=now)
    assert _work_item(resolver, reported).search_substitute_date is False
    assert resolver._clock_anchors[REGISTRY_ID] is before
    assert resolver._locks[REGISTRY_ID] is lock


@pytest.mark.asyncio
async def test_an_eid_both_clocks_explain_is_no_restart(at: Any) -> None:
    """Where the windows of anchor and date overlap, the known clock stands."""
    resolver = _new_resolver(identities=[_identity(pair_date=None)])
    epoch = NOW - 3000
    anchor = _anchor(epoch=epoch, pair_date=None, learned_at=NOW - 1000)
    resolver._clock_anchors[REGISTRY_ID] = anchor
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _restarted_eid(NOW, epoch)) is not None
    lock = resolver._locks[REGISTRY_ID]
    # The date windows contain the same EID, with the smaller offset.
    now = NOW + 2 * ROTATION_PERIOD
    resolver.identities = [
        _identity(pair_date=epoch, pair_date_is_fallback=True),
    ]
    at(now)
    await resolver.async_refresh(wait=True)
    eid = _restarted_eid(now, epoch)
    assert "pair_date" in resolver._lookup_metadata[eid]["timestamp_bases"]
    # Which basis is listed first depends on the offsets; force the date.
    resolver._lookup_metadata[eid]["timestamp_basis"] = "pair_date"

    assert _hear(resolver, eid) is not None

    assert resolver._clock_anchors[REGISTRY_ID] is anchor
    assert resolver._locks[REGISTRY_ID] is lock


@pytest.mark.asyncio
async def test_a_restart_seen_through_one_account_serves_the_other(at: Any) -> None:
    """The date reaches one account only; one tracker still runs one clock."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None), _shared())
    date = NOW + 2000
    resolver.identities = [
        _identity(pair_date=date, pair_date_is_fallback=True),
        _shared(),
    ]
    now = date + 60
    at(now)
    await resolver.async_refresh(wait=True)
    first = resolver.resolve_eid_all(_restarted_eid(now, date))
    assert {m.device_id for m in first} == {REGISTRY_ID}
    assert "reg-b" not in resolver._locks

    now += 1000
    at(now)
    await resolver.async_refresh(wait=True)

    both = resolver.resolve_eid_all(_restarted_eid(now, date))
    assert {m.device_id for m in both} == {REGISTRY_ID, "reg-b"}


@pytest.mark.asyncio
async def test_an_older_sighting_does_not_move_the_clock(at: Any) -> None:
    """A replayed advertisement older than the lock's sighting changes nothing."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    anchor = resolver._clock_anchors[REGISTRY_ID]
    date = NOW + 2000
    resolver.identities = [_identity(pair_date=date, pair_date_is_fallback=True)]
    now = date + 60
    at(now)
    await resolver.async_refresh(wait=True)
    monotonic = time.monotonic()
    assert _hear(resolver, _tracker_eid(now), observed_at=monotonic) is not None

    _hear(resolver, _restarted_eid(now, date), observed_at=monotonic - 30)

    assert resolver._clock_anchors[REGISTRY_ID] is anchor


def test_an_offset_from_an_earlier_date_does_not_narrow_the_search() -> None:
    """The windows around the substitute date keep their full width."""
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor(pair_date=None)
    lock = EIDGenerationLock(
        device_id=REGISTRY_ID,
        canonical_id="can-pop",
        variant=LEGACY.value,
        advertisement_reversed=False,
        eid_length=20,
        rotation_timestamp=_tracker_counter(NOW),
        frame_type=None,
        time_basis=CLOCK_ANCHOR_TIME_BASIS,
        created_at=NOW,
    )
    resolver._locks[REGISTRY_ID] = lock
    identity = _identity(pair_date=NOW - 60 * 60, pair_date_is_fallback=True)

    def date_windows() -> list[int]:
        by_basis, _ = _relative_windows(resolver, _work_item(resolver, identity))
        return [window.timestamp for window in by_basis["pair_date"].windows]

    plain = date_windows()
    resolver._known_offsets[(REGISTRY_ID, "pair_date")] = 2 * ROTATION_PERIOD

    assert date_windows() == plain


@pytest.mark.parametrize("delay", [0, 1, 3])
@pytest.mark.asyncio
async def test_a_shared_tracker_follows_whichever_account_sees_the_date_first(
    at: Any, delay: int
) -> None:
    """The lock of one account says nothing about the clock of the other's.

    The first account lost its lock and finds the restarted clock by the date
    (basis ``pair_date``); the second still holds the lock on the old clock
    and gets the date ``delay`` builds later. From then on it must not miss.
    """
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None), _shared())
    date = NOW + 2000
    fresh = {"pair_date": date, "pair_date_is_fallback": True}
    second = _identity(registry_id="reg-b", config_entry_id="entry-b", pair_date=None)
    resolver._clear_lock_state(REGISTRY_ID)
    now = date + 60
    for build in range(delay + 8):
        if build == delay:
            second = _identity(registry_id="reg-b", config_entry_id="entry-b", **fresh)
        resolver.identities = [_identity(**fresh), second]
        at(now)
        await resolver.async_refresh(wait=True)
        matches = resolver.resolve_eid_all(_restarted_eid(now, date))
        assert REGISTRY_ID in {m.device_id for m in matches}
        if build >= delay:
            assert "reg-b" in {m.device_id for m in matches}, build
            assert resolver._known_timebases.get("reg-b") == CLOCK_ANCHOR_TIME_BASIS
        now += 1000

    assert {lock.time_basis for lock in resolver._locks.values()} == {
        CLOCK_ANCHOR_TIME_BASIS
    }


@pytest.mark.asyncio
async def test_the_fixed_eid_of_a_diy_tracker_teaches_no_clock(at: Any) -> None:
    """It is the EID of counter 0 at any time, also shortly after a date."""
    date = NOW + 2000
    identity = _identity(
        pair_date=date,
        pair_date_is_fallback=True,
        fast_pair_model_id=mcu_fast_pair_model_id,
    )
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    anchor = resolver._clock_anchors[REGISTRY_ID]
    resolver.identities = [identity]
    at(date + 60)
    await resolver.async_refresh(wait=True)

    fixed = generate_eid_variant(EIK, 0, LEGACY)
    bases = resolver._lookup_metadata[fixed]["timestamp_bases"]
    assert {"mcu_static", "pair_date"} <= set(bases)
    assert _hear(resolver, fixed) is not None

    assert resolver._clock_anchors[REGISTRY_ID] is anchor


_FAR = 100 * ROTATION_PERIOD


@pytest.mark.parametrize(
    ("basis", "lock_basis", "anchor_shift", "change", "expected"),
    [
        pytest.param("lock_tracking", "clock_anchor", 0, {}, 0, id="own_lock"),
        pytest.param("lock_tracking", None, 0, {}, 0, id="lock_of_another_account"),
        pytest.param("clock_anchor", "clock_anchor", 0, {}, 0, id="own_windows"),
        pytest.param("clock_anchor", None, 0, {}, 0, id="own_windows_no_lock"),
        pytest.param("pair_date", "clock_anchor", 0, {}, 0, id="date_and_anchor"),
        pytest.param("pair_date", None, 0, {}, 0, id="date_and_anchor_no_lock"),
        pytest.param("pair_date", "pair_date", 0, {}, None, id="lock_on_a_date"),
        pytest.param("pair_date", "clock_anchor", _FAR, {}, None, id="no_date_fits"),
        pytest.param(
            "pair_date", None, None, {"date": NOW}, None, id="no_anchor_no_lock"
        ),
        pytest.param(
            "pair_date",
            "pair_date",
            None,
            {"date": NOW},
            None,
            id="no_anchor_lock_on_a_date",
        ),
        pytest.param(
            "pair_date",
            "clock_anchor",
            _FAR,
            {"date": NOW, "key_fingerprint": None},
            None,
            id="no_fingerprint",
        ),
        pytest.param(
            "pair_date",
            "clock_anchor",
            _FAR,
            {"date": NOW, "key_fingerprint": b"other"},
            None,
            id="another_key",
        ),
    ],
)
@pytest.mark.asyncio
async def test_a_sighting_that_is_no_restart_keeps_the_anchor(  # noqa: PLR0913
    at: Any,
    basis: str,
    lock_basis: str | None,
    anchor_shift: int | None,
    change: dict[str, Any],
    expected: int | None,
) -> None:
    """``anchor_shift`` moves the anchor off the clock; ``None`` makes it foreign.

    ``date`` replaces the date of the device by one the counter fits.
    """
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    metadata = {
        **resolver._lookup_metadata[_tracker_eid(NOW)],
        "timestamp_basis": basis,
        **{key: value for key, value in change.items() if key != "date"},
    }
    lock = resolver._locks[REGISTRY_ID]
    if lock_basis is not None:
        lock.time_basis = lock_basis
    learned = resolver._clock_anchors[REGISTRY_ID]
    if "date" in change:
        resolver._cached_identities = [
            _identity(pair_date=learned.epoch, pair_date_is_fallback=True)
        ]
    anchor = (
        replace(learned, key_fingerprint="0" * len(learned.key_fingerprint))
        if anchor_shift is None
        else replace(learned, epoch=learned.epoch - anchor_shift)
    )
    resolver._clock_anchors[REGISTRY_ID] = anchor

    offset = resolver._offset_to_learned_clock(
        REGISTRY_ID,
        None if lock_basis is None else lock,
        metadata=metadata,
        observed_at=NOW,
    )

    assert offset == expected
    assert resolver._locks[REGISTRY_ID] is lock
    assert resolver._clock_anchors[REGISTRY_ID] is anchor


@pytest.mark.parametrize(
    ("windows", "learned"), [(6, True), (-6, True), (7, False), (-7, False)]
)
@pytest.mark.asyncio
async def test_a_restart_counts_up_to_one_window_past_the_date_windows(
    at: Any, windows: int, learned: bool
) -> None:
    """The EID may be heard up to one rotation after its windows were built."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    metadata = {
        **resolver._lookup_metadata[_tracker_eid(NOW)],
        "timestamp_basis": "pair_date",
    }
    date = NOW - metadata["rotation_timestamp"] - windows * ROTATION_PERIOD
    resolver._cached_identities = [
        _identity(pair_date=date, pair_date_is_fallback=True)
    ]
    anchor = resolver._clock_anchors[REGISTRY_ID]
    anchor = replace(anchor, epoch=anchor.epoch - _FAR)
    resolver._clock_anchors[REGISTRY_ID] = anchor

    offset = resolver._offset_to_learned_clock(
        REGISTRY_ID, None, metadata=metadata, observed_at=NOW
    )

    assert offset == (0 if learned else None)
    assert (resolver._clock_anchors[REGISTRY_ID] is not anchor) is learned


@pytest.mark.asyncio
async def test_a_lock_made_beside_that_of_another_account_is_on_the_anchor(
    at: Any,
) -> None:
    """The EID carries the basis of the other lock; the new one must not."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None), _shared())
    resolver._clear_lock_state("reg-b")
    await resolver.async_refresh(wait=True)
    eid = _tracker_eid(NOW)
    assert resolver._lookup_metadata[eid]["timestamp_basis"] == "lock_tracking"

    assert "reg-b" in {match.device_id for match in resolver.resolve_eid_all(eid)}

    assert resolver._locks["reg-b"].time_basis == CLOCK_ANCHOR_TIME_BASIS
    assert resolver._known_timebases["reg-b"] == CLOCK_ANCHOR_TIME_BASIS


async def _sightings(
    resolver: _Resolver, at: Any, zero: int, times: range
) -> list[set[str]]:
    """Build and hear the clock started at ``zero`` at each of ``times``."""
    seen = []
    for now in times:
        at(now)
        await resolver.async_refresh(wait=True)
        matches = resolver.resolve_eid_all(_restarted_eid(now, zero))
        seen.append({match.device_id for match in matches})
    return seen


@pytest.fixture
def clocks() -> Iterator[Any]:
    """Run the wall clock and the monotonic clock together, from ``NOW``.

    ``clocks(elapsed, step)`` sets the time that has really passed and by how
    much the system clock was set meanwhile, which only the wall clock shows.
    """
    state = {"elapsed": 0, "step": 0}

    def _wall() -> float:
        return float(NOW + state["elapsed"] + state["step"])

    def _observed(_time: float | None) -> Any:
        return resolver_module.ObservationClock(
            monotonic=float(state["elapsed"]), wall=_wall()
        )

    def _set(elapsed: int, step: int = 0) -> None:
        state.update(elapsed=elapsed, step=step)

    with (
        patch("time.time", side_effect=_wall),
        patch.object(resolver_module, "_observation_clock", _observed),
    ):
        yield _set


@pytest.mark.parametrize("date_fits", [True, False], ids=["date_fits", "no_date"])
@pytest.mark.parametrize("restored", [True, False], ids=["set_back", "stays"])
@pytest.mark.parametrize("rebuilt", [True, False], ids=["rebuilt", "old_table"])
@pytest.mark.parametrize("step", [-4 * 3600, 2 * 3600])
@pytest.mark.asyncio
async def test_a_step_of_the_system_clock_loses_no_tracker(
    clocks: Any, step: int, rebuilt: bool, restored: bool, date_fits: bool
) -> None:
    """Neither account may lose the tracker, whatever date fits the wrong clock.

    The run is longer than a lock lives, so that a wrong anchor shows.
    """
    anchor = _anchor(pair_date=None)
    date = anchor.epoch + step if date_fits else None
    resolver = _new_resolver(
        identities=[
            _identity(pair_date=date, pair_date_is_fallback=date_fits),
            _shared(),
        ]
    )
    resolver._clock_anchors[REGISTRY_ID] = anchor

    for elapsed in range(0, 21_000, 1000):
        stepped = elapsed >= 1000 and not (restored and elapsed >= 2000)
        clocks(elapsed, step if stepped else 0)
        if rebuilt or elapsed not in (1000, 2000):
            # Else the first sighting after the step meets the table built before.
            await resolver.async_refresh(wait=True)
        eid = _restarted_eid(NOW + elapsed, anchor.epoch)
        heard = {match.device_id for match in resolver.resolve_eid_all(eid)}
        assert heard == {REGISTRY_ID, "reg-b"}, elapsed

    assert resolver._clock_anchors == {REGISTRY_ID: anchor}


@pytest.mark.parametrize("replayed", [None, "before_build", "after_build"])
@pytest.mark.parametrize("away", [7200, 8 * 3600])
@pytest.mark.asyncio
async def test_a_suspended_host_keeps_the_tracker(
    clocks: Any, away: int, replayed: str | None
) -> None:
    """The monotonic clock stood still; the wall clock and the anchor are right.

    The advertisement of before the pause, delivered again, fits the monotonic
    clock and must not be taken for a step of the system clock.
    """
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    anchor = resolver._clock_anchors[REGISTRY_ID]
    clocks(60, away)
    if replayed == "after_build":
        await resolver.async_refresh(wait=True)
    if replayed is not None:
        _hear(resolver, _tracker_eid(NOW))

    for elapsed in range(1000, 9000, 1000):
        clocks(elapsed, away)
        await resolver.async_refresh(wait=True)
        assert _hear(resolver, _tracker_eid(NOW + elapsed + away)) is not None

    assert resolver._clock_anchors == {REGISTRY_ID: anchor}
    assert _work_item(resolver, _identity(pair_date=None)).clock_step == 0


@pytest.mark.parametrize("step", [-5500, -4500, -3000, 3000, 4500, 5500])
@pytest.mark.asyncio
async def test_a_step_near_the_reach_of_the_windows_loses_no_tracker(
    clocks: Any, step: int
) -> None:
    """Both readings overlap; the offset learned in one must not hide the other."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))

    for elapsed in range(500, 12_500, 500):
        clocks(elapsed, step)
        if elapsed % 1000 == 0:
            await resolver.async_refresh(wait=True)
        assert _hear(resolver, _tracker_eid(NOW + elapsed)) is not None, elapsed


@pytest.mark.parametrize(
    ("off", "step"),
    [(-1200, -3600), (-3600, -7200), (2400, 3600), (2400, 5400)],
)
@pytest.mark.asyncio
async def test_a_step_loses_no_tracker_that_runs_beside_its_anchor(
    clocks: Any, off: int, step: int
) -> None:
    """The step may bring the tracker nearer to the anchor on the wrong clock.

    Both readings then explain it, and an offset measured in one of them must
    not be applied to the other, whether the anchor or the lock found the EID.
    """
    resolver = _new_resolver(identities=[_identity(pair_date=None)])
    anchor = _anchor(pair_date=None)
    resolver._clock_anchors[REGISTRY_ID] = anchor

    for elapsed in range(0, 24_000, 480):
        clocks(elapsed, step if elapsed >= 6000 else 0)
        if elapsed % 960 == 0:
            await resolver.async_refresh(wait=True)
        eid = _restarted_eid(NOW + elapsed + off, anchor.epoch)
        assert _hear(resolver, eid) is not None, elapsed

    assert resolver._clock_anchors == {REGISTRY_ID: anchor}


@pytest.mark.parametrize(
    ("step", "expected"),
    [(1024, 0), (1025, 1025), (-1024, 0), (-1025, -1025)],
)
@pytest.mark.asyncio
async def test_a_build_reads_the_step_off_the_lead_of_the_anchor(
    clocks: Any, step: int, expected: int
) -> None:
    """Only the anchor the lead was measured with gets the second reading."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    clocks(600, step)

    assert _work_item(resolver, _identity(pair_date=None)).clock_step == expected

    anchor = resolver._clock_anchors[REGISTRY_ID]
    resolver._clock_anchors[REGISTRY_ID] = replace(anchor, epoch=anchor.epoch + 1)
    assert _work_item(resolver, _identity(pair_date=None)).clock_step == 0


@pytest.mark.parametrize(
    ("hint", "readings"), [(None, 2), ("clock_anchor", 2), ("pair_date", 0)]
)
def test_the_second_reading_goes_where_the_anchor_is_searched(
    hint: str | None, readings: int
) -> None:
    """A device whose basis is a date gets no windows of the anchor at all."""
    resolver = _new_resolver()
    resolver._clock_anchors[REGISTRY_ID] = _anchor()
    item = replace(_work_item(resolver), basis_hint=hint, clock_step=_FAR)
    params = resolver._build_rotation_params()

    specs, _invalid = resolver._compute_relative_windows(
        item,
        now_unix=NOW,
        params=params,
        min_relative_window=params.min_relative_window,
        allow_unix_basis=True,
    )

    now = NOW - _anchor().epoch
    counters = [s.candidate_value for s in specs if s.time_basis == "clock_anchor"]
    assert counters == [now, now - _FAR][:readings]


@pytest.mark.parametrize(
    ("windows", "monotonic", "epoch_known", "explained"),
    [
        (5, 60.0, True, True),
        (-5, 60.0, True, True),
        (6, 60.0, True, False),
        (-6, 60.0, True, False),
        (0, None, True, False),
        (0, 60.0, False, False),
    ],
)
@pytest.mark.asyncio
async def test_a_step_is_only_seen_against_the_lead_of_this_anchor(
    clocks: Any,
    windows: int,
    monotonic: float | None,
    epoch_known: bool,
    explained: bool,
) -> None:
    """What fits on neither clock, or cannot be compared, is a restart.

    Here near a date the counter fits on the clock as it was set.
    """
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    metadata = resolver._lookup_metadata[_tracker_eid(NOW)]
    anchor = resolver._clock_anchors[REGISTRY_ID]
    if not epoch_known:
        anchor = replace(anchor, epoch=anchor.epoch + 1)
        resolver._clock_anchors[REGISTRY_ID] = anchor
    counter = metadata["rotation_timestamp"] + windows * ROTATION_PERIOD
    now = NOW + 60 + _FAR
    resolver._cached_identities = [
        _identity(pair_date=now - counter, pair_date_is_fallback=True)
    ]

    offset = resolver._offset_to_learned_clock(
        REGISTRY_ID,
        resolver._locks[REGISTRY_ID],
        metadata={
            **metadata,
            "rotation_timestamp": counter,
            "timestamp_basis": "pair_date",
        },
        observed_at=now,
        observed_monotonic=monotonic,
    )

    assert offset == (windows * ROTATION_PERIOD if explained else 0)
    assert (resolver._clock_anchors[REGISTRY_ID] is anchor) is explained
    assert (REGISTRY_ID in resolver._locks) is explained


@pytest.mark.asyncio
async def test_a_counter_that_fits_neither_clock_leaves_the_lead_alone(
    clocks: Any,
) -> None:
    """Else the clock before the step would be forgotten with the tracker on it."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    leads = dict(resolver._anchor_wall_leads)
    epoch = resolver._clock_anchors[REGISTRY_ID].epoch
    now = NOW + 60 + _FAR

    offset = resolver._offset_to_clock_anchor(
        next(iter(leads)),
        epoch,
        now - epoch + 6 * ROTATION_PERIOD,
        observed_at=now,
        observed_monotonic=60.0,
    )

    assert offset is None
    assert resolver._anchor_wall_leads == leads


@pytest.mark.asyncio
async def test_an_eid_of_the_anchor_windows_teaches_no_restart(at: Any) -> None:
    """The windows of the anchor hold no clock that started at a date."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    metadata = resolver._lookup_metadata[_tracker_eid(NOW)]
    assert metadata["timestamp_basis"] == CLOCK_ANCHOR_TIME_BASIS
    learned = resolver._clock_anchors[REGISTRY_ID]
    resolver._cached_identities = [
        _identity(pair_date=learned.epoch, pair_date_is_fallback=True)
    ]
    anchor = replace(learned, epoch=learned.epoch - _FAR)
    resolver._clock_anchors[REGISTRY_ID] = anchor

    offset = resolver._offset_to_learned_clock(
        REGISTRY_ID, None, metadata=metadata, observed_at=NOW
    )

    assert offset is None
    assert resolver._clock_anchors[REGISTRY_ID] is anchor


@pytest.mark.asyncio
async def test_two_restarts_within_the_reach_do_not_leave_the_anchor_behind(
    at: Any,
) -> None:
    """Each is near enough to the lock, both together are too far for the anchor."""
    resolver = _new_resolver(identities=[_identity(pair_date=None)])
    step = 3 * ROTATION_PERIOD
    first = NOW - 3000
    resolver._clock_anchors[REGISTRY_ID] = replace(
        _anchor(pair_date=None), epoch=first, learned_at=NOW - 1
    )
    assert await _sightings(resolver, at, first, range(NOW, NOW + 1)) == [{REGISTRY_ID}]
    resolver._clear_lock_state(REGISTRY_ID)
    for restart in (1, 2):
        zero = first + restart * step
        resolver.identities = [_identity(pair_date=zero, pair_date_is_fallback=True)]
        start = max(NOW, zero) + 60
        times = range(start, start + (2 if restart == 1 else 18) * 1000, 1000)
        assert all(await _sightings(resolver, at, zero, times))


@pytest.mark.parametrize("is_fallback", [True, False], ids=["substitute", "reported"])
@pytest.mark.asyncio
async def test_a_restart_seen_without_a_lock_serves_every_account(
    at: Any, is_fallback: bool
) -> None:
    """The second account never gets a date; the anchor is its only way."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None), _shared())
    date = NOW + 2000
    resolver.identities = [
        _identity(pair_date=date, pair_date_is_fallback=is_fallback),
        _identity(registry_id="reg-b", config_entry_id="entry-b", pair_date=None),
    ]
    resolver._clear_lock_state(REGISTRY_ID)
    resolver._clear_lock_state("reg-b")

    seen = await _sightings(resolver, at, date, range(date + 60, date + 9060, 1000))

    assert seen[0] == {REGISTRY_ID}
    assert seen[1:] == [{REGISTRY_ID, "reg-b"}] * 8


@pytest.mark.asyncio
async def test_a_clock_found_without_a_lock_outlives_a_change_of_the_date(
    at: Any,
) -> None:
    """The substitute date may change again without another provisioning."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    date = NOW + 2000
    resolver.identities = [_identity(pair_date=date, pair_date_is_fallback=True)]
    resolver._clear_lock_state(REGISTRY_ID)
    now = date + 60
    assert await _sightings(resolver, at, date, range(now, now + 1)) == [{REGISTRY_ID}]

    later = date + 20 * ROTATION_PERIOD
    resolver.identities = [_identity(pair_date=later, pair_date_is_fallback=True)]
    resolver._clear_lock_state(REGISTRY_ID)

    assert all(await _sightings(resolver, at, date, range(later, later + 5000, 1000)))


@pytest.mark.asyncio
async def test_a_restart_is_learned_once(at: Any) -> None:
    """Later sightings before the next build find the EID by the date again."""
    resolver = await _locked_on_the_learned_clock(_identity(pair_date=None))
    date = NOW + 2000
    resolver.identities = [_identity(pair_date=date, pair_date_is_fallback=True)]
    now = date + 60
    at(now)
    await resolver.async_refresh(wait=True)
    assert _hear(resolver, _restarted_eid(now, date)) is not None
    anchor = resolver._clock_anchors[REGISTRY_ID]
    lock = resolver._locks[REGISTRY_ID]

    assert _hear(resolver, _restarted_eid(now, date)) is not None

    assert resolver._clock_anchors[REGISTRY_ID] is anchor
    assert resolver._locks[REGISTRY_ID] is lock
    assert lock.drift_offset == 0


@pytest.mark.parametrize(
    ("counter", "clock", "distance"),
    [
        (0, 1023, 0),
        (2048, 1024, 1024),
        (0, 2047, -1024),
        (0, FHNA_COUNTER_MASK, ROTATION_PERIOD),
        (FHNA_COUNTER_MASK + 1 - ROTATION_PERIOD, 0, -ROTATION_PERIOD),
    ],
)
def test_the_distance_of_a_counter_wraps(
    counter: int, clock: int, distance: int
) -> None:
    """The tracker's counter is 32 bits wide; the shorter way round counts."""
    assert resolver_module._counter_distance(counter, clock) == distance
