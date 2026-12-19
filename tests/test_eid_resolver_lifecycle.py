# tests/test_eid_resolver_lifecycle.py
"""Lifecycle management tests for the EID resolver (stop, cleanup)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.config_entries import ConfigEntryState

import custom_components.googlefindmy as gfm
from custom_components.googlefindmy.const import DATA_EID_RESOLVER, DOMAIN
from custom_components.googlefindmy.eid_resolver import (
    ConfirmedSighting,
    EIDGenerationLock,
    EidVariant,
    GoogleFindMyEIDResolver,
    UwtSource,
    identity_key_fingerprint,
)
from tests.helpers.config_entries_stub import make_config_entry


def _fake_hass() -> SimpleNamespace:
    """Return a minimal hass stand-in.

    For sync tests, coroutines are closed to avoid 'never awaited' warnings.
    For async tests, use _fake_hass_async() instead.
    """

    def _close_coro(coro, name=None):
        """Close coroutine in sync context to avoid RuntimeWarning."""
        if hasattr(coro, "close"):
            coro.close()

    return SimpleNamespace(
        async_create_task=_close_coro,
        async_create_background_task=_close_coro,
    )


def _fake_hass_async() -> SimpleNamespace:
    """Return a minimal hass stand-in for async tests."""
    return SimpleNamespace(
        async_create_task=lambda coro, name=None: asyncio.create_task(coro),
        async_create_background_task=lambda coro, name=None: asyncio.create_task(coro),
    )


def _build_resolver() -> GoogleFindMyEIDResolver:
    """Build a resolver with pre-populated state for stop() testing."""
    resolver = GoogleFindMyEIDResolver.__new__(GoogleFindMyEIDResolver)
    resolver.hass = _fake_hass()
    resolver._lookup = {b"test": MagicMock()}
    resolver._lookup_metadata = {b"test": {"variant": "test"}}
    resolver._locks = {
        "device-1": EIDGenerationLock(
            device_id="device-1",
            canonical_id="canonical-1",
            variant=EidVariant.MODERN_P256_X32_BE.value,
            advertisement_reversed=False,
            eid_length=32,
        )
    }
    resolver._persisted_locks = dict(resolver._locks)
    resolver._known_offsets = {}
    resolver._known_advertisement_reversed = {}
    resolver._known_timebases = {}
    resolver._decryption_status = {}
    resolver._last_lock_confirmation = {}
    resolver._confirmed_sightings = {}
    resolver._provisioning_warn_at = {}
    resolver._truncated_frame_log_at = {}
    resolver._refresh_lock = asyncio.Lock()
    resolver._pending_refresh = False
    resolver._unsub_interval = None
    resolver._unsub_alignment = None
    resolver._load_task = None
    return resolver


def test_stop_clears_all_caches() -> None:
    """stop() should clear lookup, metadata, locks, and persisted_locks."""
    resolver = _build_resolver()

    assert resolver._lookup
    assert resolver._lookup_metadata
    assert resolver._locks
    assert resolver._persisted_locks

    resolver.stop()

    assert resolver._lookup == {}
    assert resolver._lookup_metadata == {}
    assert resolver._locks == {}
    assert resolver._persisted_locks == {}


def test_stop_cancels_unsub_callbacks() -> None:
    """stop() should call unsub callbacks and set them to None."""
    resolver = _build_resolver()

    alignment_unsub = MagicMock()
    interval_unsub = MagicMock()
    resolver._unsub_alignment = alignment_unsub
    resolver._unsub_interval = interval_unsub

    resolver.stop()

    alignment_unsub.assert_called_once()
    interval_unsub.assert_called_once()
    assert resolver._unsub_alignment is None
    assert resolver._unsub_interval is None


def test_stop_handles_none_unsub_gracefully() -> None:
    """stop() should not crash when unsub callbacks are None."""
    resolver = _build_resolver()
    resolver._unsub_alignment = None
    resolver._unsub_interval = None

    # Should not raise
    resolver.stop()

    assert resolver._unsub_alignment is None
    assert resolver._unsub_interval is None


@pytest.mark.asyncio
async def test_stop_cancels_running_load_task() -> None:
    """stop() should cancel a running _load_task."""
    resolver = _build_resolver()

    # Create a long-running task
    async def slow_load() -> None:
        await asyncio.sleep(10)

    resolver._load_task = asyncio.create_task(slow_load())
    assert not resolver._load_task.done()

    resolver.stop()

    # Task should be cancelled
    assert resolver._load_task is None

    # Give the event loop a chance to process the cancellation
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_wait_stopped_awaits_cancelled_drain_and_load_tasks() -> None:
    """stop() cancels both tasks; async_wait_stopped() returns once they ended."""
    resolver = _build_resolver()
    started = asyncio.Event()

    async def blocked() -> None:
        started.set()
        await asyncio.Event().wait()

    async def slow_cleanup() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            # Ends several loop turns after the cancel, unlike the drain task.
            for _ in range(5):
                await asyncio.sleep(0)

    load_task = asyncio.create_task(slow_cleanup())
    drain_task = asyncio.create_task(blocked())
    resolver._load_task = load_task
    resolver._refresh_drain_task = drain_task
    await started.wait()

    resolver.stop()
    await resolver.async_wait_stopped()

    assert load_task.cancelled()
    assert drain_task.cancelled()
    # Nothing is left to await a second time.
    await resolver.async_wait_stopped()


@pytest.mark.asyncio
async def test_wait_stopped_logs_only_the_type_of_a_task_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A task that failed before it was cancelled is logged by type only."""
    resolver = _build_resolver()
    gate = asyncio.Event()

    async def fails() -> None:
        await gate.wait()
        raise RuntimeError("secret-detail")

    task = asyncio.create_task(fails())
    resolver._stop_cancelled_tasks = [task]
    gate.set()
    caplog.set_level("DEBUG")

    await resolver.async_wait_stopped()

    assert task.done() and not task.cancelled()
    warnings = [r for r in caplog.records if r.levelname == "WARNING"]
    assert [r.getMessage() for r in warnings] == [
        "EID resolver task ended with RuntimeError while stopping"
    ]
    assert "secret-detail" not in caplog.text


@pytest.mark.asyncio
async def test_wait_stopped_logs_nothing_for_a_task_that_returned(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A task that ignored the cancel and returned normally is not logged."""
    resolver = _build_resolver()
    started = asyncio.Event()

    async def ignores_cancel() -> None:
        try:
            started.set()
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return

    task = asyncio.create_task(ignores_cancel())
    await started.wait()
    task.cancel()
    resolver._stop_cancelled_tasks = [task]
    caplog.set_level("DEBUG")

    await resolver.async_wait_stopped()

    assert task.done() and not task.cancelled()
    assert "while stopping" not in caplog.text


@pytest.mark.asyncio
async def test_wait_stopped_passes_on_a_cancellation_of_the_caller() -> None:
    """Cancelling the waiter raises CancelledError in it, not swallowed."""
    resolver = _build_resolver()
    started = asyncio.Event()
    stopping = asyncio.Event()
    finish = asyncio.Event()

    async def slow_to_stop() -> None:
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            stopping.set()
            await finish.wait()

    task = asyncio.create_task(slow_to_stop())
    await started.wait()
    task.cancel()
    resolver._stop_cancelled_tasks = [task]
    waiter = asyncio.create_task(resolver.async_wait_stopped())
    # The task reaches its finally first, then the waiter enters asyncio.wait
    # (ready callbacks run in FIFO order) before this test resumes.
    await stopping.wait()
    assert not waiter.done()

    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert waiter.cancelled()

    finish.set()
    await asyncio.wait([task])


class _SlowStore:
    """Storage double: a write takes effect once ``release`` is set."""

    def __init__(self) -> None:
        self.payload: list[dict[str, Any]] | None = None
        self.writing = asyncio.Event()
        self.release = asyncio.Event()

    async def async_save(self, payload: list[dict[str, Any]]) -> None:
        self.writing.set()
        await self.release.wait()
        self.payload = payload

    async def started(self) -> None:
        """Wait for the write; fail instead of hanging if it never starts."""
        await asyncio.wait_for(self.writing.wait(), timeout=5)


def _task_helper(result: str) -> Callable[..., Any]:
    """Return a ``hass`` task helper of the kind ``_schedule_save`` accepts."""

    def helper(coro: Coroutine[Any, Any, None], name: str | None = None) -> Any:
        if result == "none":
            return None
        if result == "coroutine":
            return coro
        return asyncio.get_running_loop().create_task(coro, name=name)

    return helper


@pytest.mark.asyncio
@pytest.mark.parametrize("helper", ["task", "none", "coroutine"])
@pytest.mark.parametrize("kind", ["lock", "anchor"])
async def test_wait_stopped_waits_for_a_running_save(kind: str, helper: str) -> None:
    """A reload must not read the file before the last write has ended."""
    resolver = _build_resolver()
    resolver.hass.async_create_background_task = _task_helper(helper)
    store = _SlowStore()
    if kind == "lock":
        resolver._store = store  # type: ignore[assignment]
        resolver._schedule_lock_save()
    else:
        anchor = MagicMock()
        anchor.to_dict.return_value = {"device_id": "device-1"}
        resolver._anchor_store = store  # type: ignore[assignment]
        resolver._clock_anchors = {"device-1": anchor}
        resolver._schedule_clock_anchor_save()
    await store.started()

    resolver.stop()
    waiter = asyncio.create_task(resolver.async_wait_stopped())
    done, _ = await asyncio.wait([waiter], timeout=0.05)
    assert not done

    store.release.set()
    await waiter
    assert store.payload is not None
    assert [entry["device_id"] for entry in store.payload] == ["device-1"]


@pytest.mark.asyncio
async def test_wait_stopped_waits_for_every_running_save() -> None:
    """A later save must not displace an earlier one that is still running."""
    resolver = _build_resolver()
    resolver.hass.async_create_background_task = _task_helper("task")
    locks, anchors = _SlowStore(), _SlowStore()
    resolver._store = locks  # type: ignore[assignment]
    resolver._anchor_store = anchors  # type: ignore[assignment]
    resolver._clock_anchors = {}
    resolver._schedule_lock_save()
    resolver._schedule_clock_anchor_save()
    await asyncio.gather(locks.started(), anchors.started())

    resolver.stop()
    waiter = asyncio.create_task(resolver.async_wait_stopped())
    anchors.release.set()
    done, _ = await asyncio.wait([waiter], timeout=0.05)
    assert not done

    locks.release.set()
    await waiter
    assert locks.payload is not None


@pytest.mark.asyncio
async def test_an_ended_save_is_not_kept() -> None:
    """The set of running writes empties itself."""
    resolver = _build_resolver()
    resolver.hass.async_create_background_task = _task_helper("task")
    store = _SlowStore()
    resolver._store = store  # type: ignore[assignment]

    resolver._schedule_lock_save()
    (task,) = resolver._save_tasks
    store.release.set()
    await task
    await asyncio.sleep(0)

    assert resolver._save_tasks == set()


@pytest.mark.asyncio
async def test_a_save_that_ended_at_once_is_not_tracked() -> None:
    """Home Assistant starts tasks eagerly; one may be done when returned."""
    resolver = _build_resolver()
    task = asyncio.create_task(asyncio.sleep(0))
    await task

    resolver._track_save(task)

    assert not getattr(resolver, "_save_tasks", None)


@pytest.mark.asyncio
async def test_a_stopped_resolver_does_not_write_the_lock_file() -> None:
    """A save that runs after ``stop()`` would write the emptied memory."""
    resolver = _build_resolver()
    resolver._store = MagicMock()
    resolver._store.async_save = AsyncMock()

    pending = resolver._async_save_locks()
    resolver.stop()
    await pending

    resolver._store.async_save.assert_not_awaited()


def test_a_stopped_resolver_schedules_no_lock_save() -> None:
    """Forgetting a device on a stopped resolver starts no write."""
    resolver = _build_resolver()
    resolver._known_timebases = {"device-1": "relative"}
    resolver.stop()

    with patch.object(GoogleFindMyEIDResolver, "_schedule_save") as save:
        resolver.reset_device_offset("device-1")

    save.assert_not_called()


@pytest.mark.asyncio
async def test_wait_stopped_skips_the_calling_task() -> None:
    """A stop() from inside the drain task must not wait for itself."""
    resolver = _build_resolver()

    async def drain() -> None:
        resolver._stop_cancelled_tasks = [asyncio.current_task()]
        await resolver.async_wait_stopped()

    await asyncio.wait_for(asyncio.create_task(drain()), timeout=1)


@pytest.mark.asyncio
async def test_release_of_last_entry_awaits_the_cancelled_drain_task() -> None:
    """When the last entry unloads, the drain task has ended on return."""
    resolver = _build_resolver()
    started = asyncio.Event()

    async def blocked() -> None:
        started.set()
        await asyncio.Event().wait()

    drain_task = asyncio.create_task(blocked())
    resolver._refresh_drain_task = drain_task
    await started.wait()
    bucket: dict[str, object] = {DATA_EID_RESOLVER: resolver}
    entry = make_config_entry(entry_id="entry_a")
    entry.state = ConfigEntryState.UNLOAD_IN_PROGRESS
    hass = SimpleNamespace(
        data={DOMAIN: bucket},
        config=SimpleNamespace(components=set()),
        config_entries=SimpleNamespace(
            async_entries=lambda domain=None: [entry],
        ),
        async_create_task=asyncio.ensure_future,
    )

    released = await gfm._async_release_shared_singletons_if_last(
        hass, bucket, "entry_a"
    )

    assert released is True
    assert drain_task.done()
    assert DATA_EID_RESOLVER not in bucket


@pytest.mark.asyncio
async def test_release_of_last_entry_awaits_a_running_save() -> None:
    """The unload of the last entry returns after the lock file is written."""
    resolver = _build_resolver()
    resolver.hass.async_create_background_task = _task_helper("task")
    store = _SlowStore()
    resolver._store = store  # type: ignore[assignment]
    resolver._schedule_lock_save()
    await store.started()
    bucket: dict[str, object] = {DATA_EID_RESOLVER: resolver}
    entry = make_config_entry(entry_id="entry_a")
    entry.state = ConfigEntryState.UNLOAD_IN_PROGRESS
    hass = SimpleNamespace(
        data={DOMAIN: bucket},
        config=SimpleNamespace(components=set()),
        config_entries=SimpleNamespace(async_entries=lambda domain=None: [entry]),
        async_create_task=asyncio.ensure_future,
    )

    release = asyncio.create_task(
        gfm._async_release_shared_singletons_if_last(hass, bucket, "entry_a")
    )
    done, _ = await asyncio.wait([release], timeout=0.05)
    assert not done

    store.release.set()
    assert await release is True
    assert store.payload is not None


@pytest.mark.asyncio
async def test_stop_handles_completed_load_task() -> None:
    """stop() should handle an already-completed _load_task."""
    resolver = _build_resolver()

    async def quick_load() -> None:
        return None

    task = asyncio.create_task(quick_load())
    await task  # Let it complete
    resolver._load_task = task

    assert resolver._load_task.done()

    # Should not raise
    resolver.stop()

    assert resolver._lookup == {}


def test_stop_handles_unsub_exception() -> None:
    """stop() should log but not raise if unsub callback fails."""
    resolver = _build_resolver()

    def failing_unsub() -> None:
        raise RuntimeError("unsub failed")

    resolver._unsub_alignment = failing_unsub
    resolver._unsub_interval = None

    # Should not raise
    resolver.stop()

    assert resolver._unsub_alignment is None
    assert resolver._lookup == {}


def test_cancel_callback_helper_handles_coroutine() -> None:
    """_cancel_callback should close coroutines properly."""

    async def sample_coro() -> None:
        await asyncio.sleep(1)

    coro = sample_coro()

    # Should not raise
    GoogleFindMyEIDResolver._cancel_callback(coro, "test coroutine")

    # Coroutine should be closed (calling close again is safe)
    coro.close()


def _lock_with_variant(variant: str) -> EIDGenerationLock:
    """Return a non-legacy lock (rotation timestamp set) with ``variant``."""

    return EIDGenerationLock(
        device_id="device-1",
        canonical_id="canonical-1",
        variant=variant,
        advertisement_reversed=False,
        eid_length=32,
        rotation_timestamp=1_700_000_000,
    )


def _identity() -> SimpleNamespace:
    """Return the identity fields read by ``_prepare_work_item``."""

    return SimpleNamespace(
        registry_id="device-1",
        canonical_id="canonical-1",
        identity_key=bytes(range(32)),
        config_entry_id="entry-1",
    )


# A variant name no release defines. ``spec_p256_x20_trunc_be`` served here
# until it became a real variant and the three tests below started to fail.
_UNKNOWN_VARIANT = "unknown_variant_for_tests"


def test_unknown_variant_fixture_is_not_a_variant() -> None:
    """The fixture must stay unknown, or the discard tests test nothing."""

    assert _UNKNOWN_VARIANT not in {variant.value for variant in EidVariant}


def test_prepare_work_item_discards_lock_with_unknown_variant() -> None:
    """A persisted lock whose variant this version does not know is discarded.

    Before AP5b the ``except ValueError`` branch mapped any unknown value to
    ``MODERN_P256_X32_BE``, so a lock written by a newer release (for example a
    reading that a later rollback removes) would silently pin the device to a
    different derivation. The lock must be dropped from memory and from the
    persisted set, and the work item must carry neither the lock nor a locked
    variant, so ``_compute_variants`` tries every known variant again.
    """

    resolver = _build_resolver()
    lock = _lock_with_variant(_UNKNOWN_VARIANT)
    resolver._locks = {"device-1": lock}
    resolver._persisted_locks = {"device-1": lock}

    item = resolver._prepare_work_item(_identity(), now_unix=1_700_000_100)

    assert item is not None
    assert item.lock is None
    assert item.locked_variant is None
    assert "device-1" not in resolver._locks
    assert "device-1" not in resolver._persisted_locks


def test_prepare_work_item_unknown_variant_logs_discard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The discard of an unknown-variant lock is logged at WARNING."""

    resolver = _build_resolver()
    lock = _lock_with_variant(_UNKNOWN_VARIANT)
    resolver._locks = {"device-1": lock}
    resolver._persisted_locks = {"device-1": lock}

    with caplog.at_level(
        "WARNING", logger="custom_components.googlefindmy.eid_resolver"
    ):
        resolver._prepare_work_item(_identity(), now_unix=1_700_000_100)

    discards = [r for r in caplog.records if "Force re-discovery" in r.getMessage()]
    assert len(discards) == 1
    assert discards[0].levelname == "WARNING"
    assert "unknown_variant=True" in discards[0].getMessage()


@pytest.mark.parametrize("variant", [v.value for v in EidVariant])
def test_prepare_work_item_keeps_lock_with_known_variant(variant: str) -> None:
    """Every known variant value loads unchanged and keeps the lock."""

    resolver = _build_resolver()
    lock = _lock_with_variant(variant)
    resolver._locks = {"device-1": lock}
    resolver._persisted_locks = {"device-1": lock}

    item = resolver._prepare_work_item(_identity(), now_unix=1_700_000_100)

    assert item is not None
    assert item.lock is lock
    assert item.locked_variant == EidVariant(variant)
    assert resolver._locks["device-1"] is lock
    assert resolver._persisted_locks["device-1"] is lock


def test_prepare_work_item_persists_unknown_variant_discard() -> None:
    """Discarding an unknown-variant lock schedules persistence.

    ``_async_save_locks`` writes ``_locks``; without a save the unchanged
    on-disk lock is reloaded at every start, and an offline device would
    re-enter the discard (and its WARNING) after each restart.
    """

    resolver = _build_resolver()
    lock = _lock_with_variant(_UNKNOWN_VARIANT)
    resolver._locks = {"device-1": lock}
    resolver._persisted_locks = {"device-1": lock}

    with patch.object(GoogleFindMyEIDResolver, "_schedule_lock_save") as save:
        resolver._prepare_work_item(_identity(), now_unix=1_700_000_100)

    save.assert_called_once_with()


def test_prepare_work_item_known_variant_schedules_no_save() -> None:
    """A lock with a known variant and unchanged canonical ID is not re-saved."""

    resolver = _build_resolver()
    lock = _lock_with_variant(EidVariant.MODERN_P256_X32_BE.value)
    resolver._locks = {"device-1": lock}
    resolver._persisted_locks = {"device-1": lock}

    with patch.object(GoogleFindMyEIDResolver, "_schedule_lock_save") as save:
        resolver._prepare_work_item(_identity(), now_unix=1_700_000_100)

    save.assert_not_called()


def test_prepare_work_item_legacy_discard_schedules_no_save() -> None:
    """Characterize the legacy discard as found: it does not schedule a save.

    Only the unknown-variant discard persists. Changing the legacy branch is a
    separate follow-up (it also keeps ``locked_variant`` set).
    """

    resolver = _build_resolver()
    lock = _lock_with_variant(EidVariant.MODERN_P256_X32_BE.value)
    lock.rotation_timestamp = None
    resolver._locks = {"device-1": lock}
    resolver._persisted_locks = {"device-1": lock}

    with patch.object(GoogleFindMyEIDResolver, "_schedule_lock_save") as save:
        item = resolver._prepare_work_item(_identity(), now_unix=1_700_000_100)

    assert item is not None
    assert item.lock is None
    assert "device-1" not in resolver._locks
    save.assert_not_called()


# --- last_confirmed_sighting(): the observation the finder reports --------

_PERIOD = 1024
_T = 1_700_000_000
_LEGACY = EidVariant.LEGACY_SECP160R1_X20_BE


def _matched_resolver() -> GoogleFindMyEIDResolver:
    """Resolver with lookup EIDs for ``dev-m`` in windows 7 and 9.

    Marker ``0x73`` is also window 7, but advertised by two devices that
    share the tracker (``dev-m`` and ``dev-n``).
    """
    from tests.test_ble_battery_sensor import _make_resolver, _match

    resolver = _make_resolver()
    for marker, window, devices in (
        (0x71, 7, ("dev-m",)),
        (0x72, 9, ("dev-m",)),
        (0x73, 7, ("dev-m", "dev-n")),
    ):
        eid = bytes([marker]) * 20
        resolver._lookup[eid] = [_match(device) for device in devices]
        resolver._lookup_metadata[eid] = {
            "variant": _LEGACY.value,
            "rotation_timestamp": window * _PERIOD,
            "timestamp_basis": "pair_date",
        }
    return resolver


def _see(
    resolver: GoogleFindMyEIDResolver,
    marker: int,
    at: int,
    *,
    monotonic: float | None = None,
) -> None:
    """Feed one sighting at wall time ``at``.

    ``monotonic`` is the advertisement time on the monotonic clock, as HA
    hands it over; by default it advances with ``at``.
    """
    from tests.test_ble_battery_sensor import _service_data_payload

    observed = float(at - _T + 50_000) if monotonic is None else monotonic
    # Delivered right when seen: _observation_clock then dates it at ``at``.
    with (
        patch("time.time", return_value=float(at)),
        patch("time.monotonic", return_value=observed),
    ):
        assert resolver.resolve_eid(
            _service_data_payload(bytes([marker]) * 20, 0), observed_at=observed
        )


def _window(resolver: GoogleFindMyEIDResolver, device: str = "dev-m") -> int | None:
    sighting = resolver.last_confirmed_sighting(device)
    return None if sighting is None else sighting.window_counter // _PERIOD


def test_sighting_records_variant_window_and_time() -> None:
    """A match records what the device advertised and when it was seen."""
    resolver = _matched_resolver()
    assert resolver.last_confirmed_sighting("dev-m") is None

    _see(resolver, 0x71, _T + 5)

    assert resolver.last_confirmed_sighting("dev-m") == ConfirmedSighting(
        variant=_LEGACY,
        window_counter=7 * _PERIOD,
        observed_at=_T + 5,
        uwt_mode=False,
        uwt_source=UwtSource.FRAME_TYPE,
    )


def test_sighting_aligns_the_window_timestamp() -> None:
    """``lock_tracking`` windows need not be aligned; the counter is."""
    resolver = _build_resolver()
    resolver._note_confirmed_sighting(
        "device-1",
        {"variant": _LEGACY.value, "rotation_timestamp": 7 * _PERIOD + 256},
        observed_at=_T,
    )

    sighting = resolver.last_confirmed_sighting("device-1")
    assert sighting is not None
    assert sighting.window_counter == 7 * _PERIOD


@pytest.mark.parametrize(
    "metadata",
    [
        {"variant": "no_such_variant", "rotation_timestamp": 7 * _PERIOD},
        {"variant": None, "rotation_timestamp": 7 * _PERIOD},
        {"variant": 7, "rotation_timestamp": 7 * _PERIOD},
        {"rotation_timestamp": 7 * _PERIOD},
        {"variant": "legacy_secp160r1_x20_be", "rotation_timestamp": True},
        {"variant": "legacy_secp160r1_x20_be", "rotation_timestamp": -_PERIOD},
        {"variant": "legacy_secp160r1_x20_be", "rotation_timestamp": 2**32},
        {"variant": "legacy_secp160r1_x20_be", "rotation_timestamp": 7.0 * _PERIOD},
        {"variant": "legacy_secp160r1_x20_be"},
    ],
    ids=[
        "unknown_variant",
        "variant_none",
        "variant_not_str",
        "variant_missing",
        "counter_bool",
        "counter_negative",
        "counter_beyond_u32",
        "counter_float",
        "counter_missing",
    ],
)
def test_sighting_with_invalid_metadata_records_nothing(
    metadata: dict[str, object],
) -> None:
    """Never raises, never records a sighting it cannot vouch for."""
    resolver = _build_resolver()
    resolver._note_confirmed_sighting("device-1", metadata, observed_at=_T)

    assert resolver.last_confirmed_sighting("device-1") is None


def test_sighting_accepts_the_largest_u32_counter() -> None:
    """The upper bound is inclusive: ``FHNA_COUNTER_MASK`` itself is valid."""
    resolver = _build_resolver()
    resolver._note_confirmed_sighting(
        "device-1",
        {"variant": _LEGACY.value, "rotation_timestamp": 2**32 - 1},
        observed_at=_T,
    )

    sighting = resolver.last_confirmed_sighting("device-1")
    assert sighting is not None
    assert sighting.window_counter == 2**32 - _PERIOD


def test_newer_window_replaces_the_sighting() -> None:
    resolver = _matched_resolver()
    _see(resolver, 0x71, _T)
    _see(resolver, 0x72, _T + 100)

    assert _window(resolver) == 9


def test_older_window_delivered_late_keeps_the_newer_one() -> None:
    """Bermuda dates an advertisement without scanner stamp "now".

    Such a late advertisement of window 7 is newer on the monotonic clock than
    the sighting of window 9 fifty seconds earlier, but carries the older
    window; the sighting stays on window 9.
    """
    resolver = _matched_resolver()
    _see(resolver, 0x72, _T)
    _see(resolver, 0x71, _T + 50)

    assert resolver.last_confirmed_sighting("dev-m") == ConfirmedSighting(
        variant=_LEGACY,
        window_counter=9 * _PERIOD,
        observed_at=_T,
        uwt_mode=False,
        uwt_source=UwtSource.FRAME_TYPE,
    )


@pytest.mark.parametrize(
    ("delay", "window"),
    [(_PERIOD, 9), (_PERIOD + 1, 7)],
    ids=["within_one_period", "after_one_period"],
)
def test_smaller_window_replaces_only_after_one_period(delay: int, window: int) -> None:
    """After more than one period a smaller counter is a restarted device."""
    resolver = _matched_resolver()
    _see(resolver, 0x72, _T)
    _see(resolver, 0x71, _T + delay)

    assert _window(resolver) == window


def test_same_window_takes_the_newer_sighting_time() -> None:
    resolver = _matched_resolver()
    _see(resolver, 0x71, _T)
    _see(resolver, 0x71, _T + 500)

    sighting = resolver.last_confirmed_sighting("dev-m")
    assert sighting is not None
    assert sighting.observed_at == _T + 500


@pytest.mark.parametrize(
    ("step_back", "kept"),
    [
        (0, True),
        (1, False),
        (500, False),
        (_PERIOD, False),
        (_PERIOD + 1, False),
        (5_000, False),
    ],
    ids=[
        "no_step",
        "step_of_1_s",
        "step_of_500_s",
        "step_of_one_period",
        "step_beyond_one_period",
        "step_of_5000_s",
    ],
)
def test_smaller_window_after_a_backward_wall_step(step_back: int, kept: bool) -> None:
    """Late older window or restarted device: undecidable, so nothing is kept.

    Any step back on the wall clock drops the entry; the same wall second is a
    late delivery and keeps it. The next sighting records the window the
    device shows, whichever case it was.
    """
    resolver = _matched_resolver()
    _see(resolver, 0x72, _T, monotonic=50_000.0)
    _see(resolver, 0x71, _T - step_back, monotonic=50_010.0)

    assert _window(resolver) == (9 if kept else None)

    _see(resolver, 0x71, _T - step_back + 30, monotonic=50_040.0)
    assert _window(resolver) == (9 if kept else 7)


def test_wall_clock_stepped_back_does_not_freeze_the_sighting() -> None:
    """Newer on the monotonic clock wins, even with an earlier wall time."""
    resolver = _matched_resolver()
    _see(resolver, 0x71, _T, monotonic=50_000.0)
    _see(resolver, 0x71, _T - 5_000, monotonic=50_010.0)

    sighting = resolver.last_confirmed_sighting("dev-m")
    assert sighting is not None
    assert sighting.observed_at == _T - 5_000


@pytest.mark.parametrize(
    ("replay_wall", "replay_monotonic"),
    [(_T + 100, 50_000.0), (_T + 100 - 2_000, 48_000.0)],
    ids=["same_wall_time", "more_than_a_period_older"],
)
def test_replayed_older_sighting_is_ignored(
    replay_wall: int, replay_monotonic: float
) -> None:
    """Older on the monotonic clock: a replay, not a new observation.

    A replay more than one period older carries a smaller counter at a wall
    time more than one period away; without the monotonic order it would look
    like a device that restarted its counter.
    """
    resolver = _matched_resolver()
    _see(resolver, 0x72, _T + 100, monotonic=50_100.0)
    _see(resolver, 0x71, replay_wall, monotonic=replay_monotonic)

    assert resolver.last_confirmed_sighting("dev-m") == ConfirmedSighting(
        variant=_LEGACY,
        window_counter=9 * _PERIOD,
        observed_at=_T + 100,
        uwt_mode=False,
        uwt_source=UwtSource.FRAME_TYPE,
    )


class _HostileBytes(bytes):
    """A bytes subclass whose length and comparison raise."""

    def __len__(self) -> int:
        raise RuntimeError("len")

    def __eq__(self, other: object) -> bool:
        raise RuntimeError("eq")

    __hash__ = bytes.__hash__


_KEY_1 = bytes(range(32))
_KEY_2 = bytes(range(32, 64))


def _keyed(window: int, key: bytes | None) -> dict[str, object]:
    """Lookup metadata of a legacy EID in ``window`` matched under ``key``."""
    meta: dict[str, object] = {
        "variant": _LEGACY.value,
        "rotation_timestamp": window * _PERIOD,
    }
    if key is not None:
        meta["key_fingerprint"] = identity_key_fingerprint(key)
    return meta


def test_sighting_carries_the_key_fingerprint_of_its_metadata() -> None:
    resolver = _build_resolver()
    resolver._note_confirmed_sighting("device-1", _keyed(7, _KEY_1), observed_at=_T)

    sighting = resolver.last_confirmed_sighting("device-1")
    assert sighting is not None
    assert sighting.key_fingerprint == identity_key_fingerprint(_KEY_1)


@pytest.mark.parametrize(
    "value",
    ["00" * 32, b"\x00" * 31, b"\x00" * 33, bytearray(32), 7, None],
    ids=["hex_str", "short", "long", "bytearray", "int", "none"],
)
def test_malformed_key_fingerprint_is_not_recorded(value: object) -> None:
    """The sighting is kept, its binding is not: the finder then sends nothing."""
    resolver = _build_resolver()
    meta = _keyed(7, None)
    meta["key_fingerprint"] = value
    resolver._note_confirmed_sighting("device-1", meta, observed_at=_T)

    sighting = resolver.last_confirmed_sighting("device-1")
    assert sighting is not None
    assert sighting.key_fingerprint is None


@pytest.mark.parametrize(
    ("new_key", "delay", "window"),
    [(_KEY_2, 50, 7), (_KEY_2, -50, 7), (_KEY_1, 50, 9)],
    ids=["new_key", "new_key_wall_stepped_back", "same_key_keeps_newer"],
)
def test_another_key_decides_replacement_regardless_of_the_counter(
    new_key: bytes, delay: int, window: int
) -> None:
    """After re-pairing the counter starts anew and is not comparable.

    Under the same key a smaller counter within one period is a late
    advertisement and is dropped; under another key it replaces, whatever
    the counters and the wall clock say.
    """
    resolver = _build_resolver()
    resolver._note_confirmed_sighting("device-1", _keyed(9, _KEY_1), observed_at=_T)
    resolver._note_confirmed_sighting(
        "device-1", _keyed(7, new_key), observed_at=_T + delay
    )

    sighting = resolver.last_confirmed_sighting("device-1")
    assert sighting is not None
    assert sighting.window_counter == window * _PERIOD
    assert sighting.key_fingerprint == identity_key_fingerprint(
        _KEY_2 if window == 7 else _KEY_1
    )


def test_hostile_key_fingerprint_does_not_raise() -> None:
    """Never raises: a bytes subclass is not taken as a fingerprint."""
    resolver = _build_resolver()
    meta = _keyed(7, None)
    meta["key_fingerprint"] = _HostileBytes(b"\x00" * 32)
    resolver._note_confirmed_sighting("device-1", meta, observed_at=_T)

    sighting = resolver.last_confirmed_sighting("device-1")
    assert sighting is not None
    assert sighting.key_fingerprint is None


def test_shared_tracker_records_a_sighting_per_device() -> None:
    resolver = _matched_resolver()
    _see(resolver, 0x73, _T)

    assert _window(resolver, "dev-m") == 7
    assert _window(resolver, "dev-n") == 7


def test_heuristic_match_records_no_sighting() -> None:
    """Phones found by the heuristic path have no lookup window to report."""
    from tests.test_ble_battery_sensor import _match, _service_data_payload

    resolver = _matched_resolver()
    with (
        patch.object(
            GoogleFindMyEIDResolver, "_heuristic_resolve", return_value=_match("dev-m")
        ),
        patch("time.time", return_value=float(_T)),
    ):
        assert resolver.resolve_eid(_service_data_payload(b"\x7f" * 20, 0))

    assert resolver.last_confirmed_sighting("dev-m") is None


def test_sighting_follows_clear_reset_and_stop() -> None:
    """Clearing, resetting or stopping drops the sighting at once."""
    resolver = _matched_resolver()
    _see(resolver, 0x71, _T)
    resolver._clear_lock_state("dev-m")
    assert resolver.last_confirmed_sighting("dev-m") is None

    resolver = _matched_resolver()
    _see(resolver, 0x71, _T)
    resolver.reset_device_offset("dev-m")
    assert resolver.last_confirmed_sighting("dev-m") is None

    resolver = _matched_resolver()
    _see(resolver, 0x71, _T)
    resolver.stop()
    assert resolver.last_confirmed_sighting("dev-m") is None
