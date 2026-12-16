# tests/test_ring_event_entity.py
"""Per-tracker event entity ``ring`` (platform ``event``, R-15).

The entity reports what Home Assistant measures about a sound request of its
own and nothing else: ``ring_start_confirmed`` when push 3 confirms the start,
``stop_reached_tracker`` when push 3 reports that a stop arrived. These tests
hold it to that contract: one entity per tracker row (none for a phone row),
available while the coordinator knows the device (present or not), triggered
synchronously by the real ``RingSessions`` chain with exactly the R-15
attributes, silent after a restart or reload, and unsubscribed on removal.
The platform is a tracker feature platform and is loaded for subentries stored
by older versions. The remaining tests pin the setup paths the platform shares
with the switch platform (scopes, deferral, recovery, labels).
"""

from __future__ import annotations

import ast
import asyncio
import logging
import types
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, get_args

import pytest
from homeassistant.config_entries import ConfigSubentry
from homeassistant.helpers.dispatcher import async_dispatcher_send

from custom_components.googlefindmy import EntityRecoveryManager, button, event
from custom_components.googlefindmy.const import (
    CONF_GOOGLE_EMAIL,
    DATA_SECRET_BUNDLE,
    DOMAIN,
    PHONE_ID_PREFIX,
    SERVICE_FEATURE_PLATFORMS,
    SERVICE_SUBENTRY_KEY,
    TRACKER_FEATURE_PLATFORMS,
    TRACKER_SUBENTRY_KEY,
)
from custom_components.googlefindmy.coordinator.locate import LocateOperations
from custom_components.googlefindmy.coordinator.ring_sessions import (
    RingEvent,
    RingEventKind,
)
from custom_components.googlefindmy.coordinator.subentry import SubentryMetadata
from custom_components.googlefindmy.ProtoDecoders.decoder import SoundActionFeedback
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_button_subentry_setup import _make_add_entities, _make_hass

_SUBENTRY_ID = "tracker-subentry"
_SERVICE_ID = "service-subentry"
_SECOND_ID = "second-subentry"
_LOGGER_NAME = "custom_components.googlefindmy"
_DEVICES = [
    {"id": "dev-a", "name": "Keys"},
    {"id": "dev-b", "name": "Backpack"},
]
_PHONE = {"id": f"{PHONE_ID_PREFIX}{'0' * 32}", "name": "Phone"}
_PLAY = "0123456789abcdef-play-0001"
_STOP = "a1b2c3d4e5f6a7b8-stop-0001"
_PUSH1_START = SoundActionFeedback(phase="start", accepted=True, executed=False)
_PUSH3_START = SoundActionFeedback(phase="start", accepted=False, executed=True)
_PUSH3_STOP = SoundActionFeedback(phase="stop", accepted=False, executed=True)
_EVENT_TYPES = ["ring_start_confirmed", "stop_reached_tracker"]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _uid(entry_id: str, identifier: str, dev_id: str) -> str:
    return f"{DOMAIN}_{entry_id}_{identifier}_{dev_id}_ring"


def _entry(subentries: dict[str, Any] | None, *, entry_id: str = "entry-ring") -> Any:
    """Config entry from the canonical factory (tests/AGENTS.md).

    ``subentries`` is handed out as the read-only mapping view the core uses;
    ``None`` leaves the attribute out (a pure test way). ``async_on_unload`` is
    attached per instance, as the factory leaves methods out on purpose.
    """
    extra: dict[str, Any] = {}
    if subentries is not None:
        extra["subentries"] = types.MappingProxyType(dict(subentries))
    entry = make_config_entry(
        entry_id=entry_id,
        data={
            DATA_SECRET_BUNDLE: {"username": "user@example.com"},
            CONF_GOOGLE_EMAIL: "user@example.com",
        },
        **extra,
    )
    unload_callbacks: list[Callable[[], None]] = []
    entry._unload_callbacks = unload_callbacks
    entry.async_on_unload = unload_callbacks.append
    return entry


def _tracker_subentry(
    subentry_id: str = _SUBENTRY_ID,
    *,
    group_key: str = TRACKER_SUBENTRY_KEY,
    features: tuple[str, ...] = ("event",),
) -> ConfigSubentry:
    return ConfigSubentry(
        data={"group_key": group_key, "features": features},
        subentry_type="tracker",
        title="Tracker",
        subentry_id=subentry_id,
    )


def _service_subentry() -> ConfigSubentry:
    return ConfigSubentry(
        data={"group_key": SERVICE_SUBENTRY_KEY, "features": ("binary_sensor",)},
        subentry_type="service",
        title="Service",
        subentry_id=_SERVICE_ID,
    )


def _coordinator(
    stub_coordinator_factory: Callable[..., type[Any]],
    hass: Any,
    entry: Any,
    *,
    devices: list[dict[str, Any]] = _DEVICES,
    hidden: frozenset[str] = frozenset(),
    failing: frozenset[str] = frozenset(),
    snapshot_callback: Callable[[str | None, str | None], list[dict[str, Any]]]
    | None = None,
) -> Any:
    """Stub coordinator with the real ring-event chain of ``LocateOperations``.

    ``subscribe_ring_events``, ``note_sound_feedback`` and ``_ring_sessions``
    are the production methods, so an event travels the real path from the
    push bookkeeping to the entity. The stable identifier differs from the key
    (in production it is the config subentry id), so a fallback to the key
    would show. ``failing`` names devices whose visibility check raises.
    """
    base = stub_coordinator_factory(data=devices, snapshot_callback=snapshot_callback)

    class _Coordinator(base):  # type: ignore[misc, valid-type]
        subscribe_ring_events = LocateOperations.subscribe_ring_events
        note_sound_feedback = LocateOperations.note_sound_feedback
        _ring_sessions = LocateOperations._ring_sessions

        def is_device_visible_in_subentry(
            self, subentry_key: str, device_id: str
        ) -> bool:
            if device_id in failing:
                raise RuntimeError("visibility index unavailable")
            return device_id not in hidden

        def is_device_present(self, device_id: str) -> bool:
            return False

        def stable_subentry_identifier(
            self, *, key: str | None = None, feature: str | None = None
        ) -> str:
            return (
                f"stable:{super().stable_subentry_identifier(key=key, feature=feature)}"
            )

    coordinator = _Coordinator(hass, cache=SimpleNamespace(entry_id=entry.entry_id))
    coordinator.config_entry = entry
    return coordinator


def _add_entities(
    hass: Any, loop: asyncio.AbstractEventLoop
) -> tuple[Any, list[tuple[Any, str | None]], list[asyncio.Task[Any]], list[int]]:
    """``_make_add_entities`` plus the size of every call."""
    inner, added, pending = _make_add_entities(hass, loop)
    calls: list[int] = []

    def _add(entities: Any, **kwargs: Any) -> None:
        entity_list = list(entities)
        calls.append(len(entity_list))
        inner(entity_list, **kwargs)

    return _add, added, pending, calls


def _registry(entry_id: str, present: set[str]) -> SimpleNamespace:
    """Entity registry double holding ``present`` event unique ids."""
    rows = {
        f"event.present_{index}": SimpleNamespace(
            domain="event",
            platform=DOMAIN,
            unique_id=unique_id,
            config_entry_id=entry_id,
        )
        for index, unique_id in enumerate(sorted(present))
    }
    return SimpleNamespace(
        entities=rows,
        async_entries_for_config_entry=lambda config_entry_id: [
            row for row in rows.values() if row.config_entry_id == config_entry_id
        ],
    )


def _signal(entry: Any) -> str:
    return f"{DOMAIN}_subentry_setup_{entry.entry_id}"


async def _run_setup(
    hass: Any, entry: Any, add_entities: Any, *, config_subentry_id: str | None = None
) -> BaseException | None:
    """Run the platform setup and return the exception it raised, if any."""
    try:
        await event.async_setup_entry(
            hass, entry, add_entities, config_subentry_id=config_subentry_id
        )
    except Exception as err:  # noqa: BLE001 - the test asserts on the outcome
        return err
    return None


async def _setup(
    stub_coordinator_factory: Callable[..., type[Any]],
    *,
    subentries: dict[str, Any] | None = None,
    devices: list[dict[str, Any]] = _DEVICES,
    hidden: frozenset[str] = frozenset(),
    recovery: bool = False,
    deferred: bool = False,
) -> tuple[Any, Any, Any, list[tuple[Any, str | None]], list[asyncio.Task[Any]]]:
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry(
        subentries if subentries is not None else {_SUBENTRY_ID: _tracker_subentry()}
    )
    coordinator = _coordinator(
        stub_coordinator_factory, hass, entry, devices=devices, hidden=hidden
    )
    runtime = SimpleNamespace(coordinator=coordinator)
    if recovery:
        runtime.entity_recovery_manager = EntityRecoveryManager(
            hass, entry, coordinator
        )
    if deferred:
        # A subentry manager makes the setup wait for the dispatcher signal,
        # as for a parent entry in production.
        runtime.subentry_manager = SimpleNamespace(
            managed_subentries=dict(entry.subentries)
        )
    entry.runtime_data = runtime
    add_entities, added, pending, _calls = _add_entities(hass, loop)
    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)
    if deferred:
        async_dispatcher_send(hass, _signal(entry), _SUBENTRY_ID)
        await asyncio.gather(*pending)
    return hass, entry, coordinator, added, pending


def _by_device(added: list[tuple[Any, str | None]]) -> dict[str, Any]:
    return {entity.device_id: entity for entity, _ in added}


def _spy(entity: Any) -> dict[str, int]:
    """Count state writes and triggers of ``entity`` (instance-level wrappers)."""
    counts = {"write": 0, "trigger": 0}
    write = entity.async_write_ha_state
    trigger = entity._trigger_event

    def _write() -> None:
        counts["write"] += 1
        write()

    def _trigger(*args: Any, **kwargs: Any) -> None:
        counts["trigger"] += 1
        trigger(*args, **kwargs)

    entity.async_write_ha_state = _write
    entity._trigger_event = _trigger
    return counts


def _accepted_play(coordinator: Any, device_id: str, play_uuid: str) -> None:
    sessions = coordinator._ring_sessions()
    sessions.note_play_pending(device_id)
    sessions.note_play(
        device_id, play_uuid, accepted=True, accepted_at=sessions.now() - 2.5
    )


# ---------------------------------------------------------------------------
# DoD tests (AP11)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ring_event_created_for_tracker_not_for_phone_row(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """One ``ring`` entity per tracker row of a tracker subentry; none for a phone row.

    A phone row (``is_phone_id``) never gets ring sessions: its pushes go to
    the phone path and are not fed into ``RingSessions``, so an entity there
    would never fire. The service subentry gets nothing either, and recovery
    expects no phone entity. The entity sits on the tracker's device, has no
    device class and no entity category, and is enabled by default.
    """
    _, entry, coordinator, added, _ = await _setup(
        stub_coordinator_factory,
        subentries={
            _SUBENTRY_ID: _tracker_subentry(),
            _SERVICE_ID: _service_subentry(),
        },
        devices=[*_DEVICES, _PHONE],
        recovery=True,
    )

    assert {(entity.unique_id, config) for entity, config in added} == {
        (_uid(entry.entry_id, _SUBENTRY_ID, dev["id"]), _SUBENTRY_ID)
        for dev in _DEVICES
    }
    manager = entry.runtime_data.entity_recovery_manager
    assert manager.expected_unique_ids_for_platform("event") == {
        _uid(entry.entry_id, _SUBENTRY_ID, dev["id"]) for dev in _DEVICES
    }
    for entity, _ in added:
        assert isinstance(entity, event.GoogleFindMyRingEventEntity)
        assert entity._attr_translation_key == "ring"
        assert entity.event_types == _EVENT_TYPES
        assert getattr(entity, "device_class", None) is None
        assert getattr(entity, "_attr_device_class", None) is None
        assert getattr(entity, "entity_category", None) is None
        assert getattr(entity, "_attr_entity_category", None) is None
        assert entity._attr_entity_registry_enabled_default is True
        locate = button.GoogleFindMyLocateButton(
            coordinator,
            dict(entity._device),
            None,
            subentry_key=TRACKER_SUBENTRY_KEY,
            subentry_identifier=_SUBENTRY_ID,
        )
        assert vars(entity.device_info) == vars(locate.device_info)
    assert sorted(get_args(RingEventKind)) == _EVENT_TYPES


@pytest.mark.asyncio
async def test_ring_event_available_when_device_absent(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """(AE-9) Available while the coordinator knows the device, present or not.

    The coordinator reports every device absent and its last update failed;
    the entity stays available, because a stop push can arrive for an absent
    tracker. A device the coordinator no longer shows is unavailable.
    """
    _, _, coordinator, added, _ = await _setup(stub_coordinator_factory)
    coordinator.last_update_success = False

    entities = _by_device(added)
    assert coordinator.is_device_present("dev-a") is False
    assert entities["dev-a"].available is True
    assert entities["dev-b"].available is True

    hidden = event.GoogleFindMyRingEventEntity(
        coordinator,
        dict(_DEVICES[1]),
        None,
        subentry_key=TRACKER_SUBENTRY_KEY,
        subentry_identifier=_SUBENTRY_ID,
    )
    coordinator.is_device_visible_in_subentry = lambda _key, dev: dev != "dev-b"
    assert hidden.available is False
    assert entities["dev-a"].available is True


@pytest.mark.asyncio
async def test_ring_event_triggers_on_start_confirmation_and_writes_entity_timestamp(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Push 3 of an own play triggers ``ring_start_confirmed`` before the feed returns.

    Push 1 of the same play triggers nothing. Push 3 triggers the event and
    one state write on the entity of that device; the state is the timestamp
    of the event. The other tracker's entity stays untouched.
    """
    _, _, coordinator, added, _ = await _setup(stub_coordinator_factory)
    entities = _by_device(added)
    spy_a = _spy(entities["dev-a"])
    spy_b = _spy(entities["dev-b"])
    _accepted_play(coordinator, "dev-a", _PLAY)

    assert coordinator.note_sound_feedback("dev-a", _PLAY, _PUSH1_START) is False
    assert spy_a == {"write": 0, "trigger": 0}
    assert entities["dev-a"].state is None

    assert coordinator.note_sound_feedback("dev-a", _PLAY, _PUSH3_START) is True

    assert spy_a == {"write": 1, "trigger": 1}
    stamp = datetime.fromisoformat(entities["dev-a"].state)
    assert stamp.tzinfo is not None
    attributes = entities["dev-a"].state_attributes
    assert attributes["event_type"] == "ring_start_confirmed"
    assert attributes["request_id"] == _PLAY[:8]
    assert attributes["seconds_since_accepted"] >= 2.5
    assert spy_b == {"write": 0, "trigger": 0}
    assert entities["dev-b"].state is None


@pytest.mark.asyncio
async def test_ring_event_triggers_on_stop_reached(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Push 3 of an own stop triggers ``stop_reached_tracker`` once.

    Sending the stop triggers nothing; its push 3 triggers the event with the
    latency since sending; a repeated push 3 of the same ID triggers nothing.
    """
    _, _, coordinator, added, _ = await _setup(stub_coordinator_factory)
    entity = _by_device(added)["dev-a"]
    spy = _spy(entity)

    coordinator._ring_sessions().note_stop_sent("dev-a", _STOP)
    assert spy == {"write": 0, "trigger": 0}

    assert coordinator.note_sound_feedback("dev-a", _STOP, _PUSH3_STOP) is True
    assert spy == {"write": 1, "trigger": 1}
    assert entity.state_attributes["event_type"] == "stop_reached_tracker"
    assert entity.state_attributes["request_id"] == _STOP[:8]
    assert entity.state_attributes["seconds_since_sent"] >= 0.0
    assert datetime.fromisoformat(entity.state).tzinfo is not None

    assert coordinator.note_sound_feedback("dev-a", _STOP, _PUSH3_STOP) is False
    assert spy == {"write": 1, "trigger": 1}


@pytest.mark.asyncio
async def test_ring_event_attributes_only_id_prefix_and_latency(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """(R-15) Attributes are ``request_id`` plus the latency of the event's kind only.

    Start: ``seconds_since_accepted``, and only when measured (an ambiguous
    play has none). Stop: ``seconds_since_sent``. A field of the other kind is
    never copied, and the entity adds no attributes of its own (no
    ``extra_state_attributes``, no "ringing" claim).
    """
    _, _, coordinator, added, _ = await _setup(stub_coordinator_factory)
    entity = _by_device(added)["dev-a"]

    sessions = coordinator._ring_sessions()
    sessions.note_play_pending("dev-a")
    sessions.note_play("dev-a", _PLAY, accepted=False, accepted_at=sessions.now())
    assert coordinator.note_sound_feedback("dev-a", _PLAY, _PUSH3_START) is True
    assert entity.state_attributes == {
        "event_type": "ring_start_confirmed",
        "request_id": _PLAY[:8],
    }

    cases: list[tuple[RingEvent, dict[str, Any]]] = [
        (
            RingEvent("ring_start_confirmed", "dev-a", "abcdefgh", 1.5, 9.0),
            {
                "event_type": "ring_start_confirmed",
                "request_id": "abcdefgh",
                "seconds_since_accepted": 1.5,
            },
        ),
        (
            RingEvent("stop_reached_tracker", "dev-a", "12345678", 7.0, 4.25),
            {
                "event_type": "stop_reached_tracker",
                "request_id": "12345678",
                "seconds_since_sent": 4.25,
            },
        ),
        (
            RingEvent("stop_reached_tracker", "dev-a", "87654321", None, None),
            {"event_type": "stop_reached_tracker", "request_id": "87654321"},
        ),
    ]
    for ring_event, expected in cases:
        entity._handle_ring_event(ring_event)
        assert entity.state_attributes == expected
    assert getattr(entity, "extra_state_attributes", None) is None
    assert not hasattr(entity, "_attr_extra_state_attributes")


@pytest.mark.asyncio
async def test_ring_event_no_trigger_after_restart(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """(AE-10) A restart or reload produces no event.

    Adding the entity writes its state but triggers nothing. After a restart
    the coordinator's sessions start empty, so a late push 3 for a play sent
    before it triggers nothing on the new entity. After a reload closes the
    sessions, a push 3 triggers nothing either.
    """
    _, _, old_coordinator, old_added, _ = await _setup(stub_coordinator_factory)
    old_entity = _by_device(old_added)["dev-a"]
    _accepted_play(old_coordinator, "dev-a", _PLAY)
    assert old_coordinator.note_sound_feedback("dev-a", _PLAY, _PUSH3_START) is True
    assert old_entity.state is not None

    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SUBENTRY_ID: _tracker_subentry()})
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, _calls = _add_entities(hass, loop)
    triggers: list[tuple[Any, ...]] = []
    original = event.GoogleFindMyRingEventEntity._trigger_event

    def _counting(self: Any, *args: Any, **kwargs: Any) -> None:
        triggers.append(args)
        original(self, *args, **kwargs)

    event.GoogleFindMyRingEventEntity._trigger_event = _counting  # type: ignore[method-assign]
    try:
        assert await _run_setup(hass, entry, add_entities) is None
        await asyncio.gather(*pending)
        entity = _by_device(added)["dev-a"]
        assert triggers == []
        assert entity.state is None

        assert coordinator.note_sound_feedback("dev-a", _PLAY, _PUSH3_START) is False
        assert triggers == []
        assert entity.state is None

        _accepted_play(coordinator, "dev-a", "fedcba9876543210-play-0002")
        coordinator._ring_sessions().close()
        assert (
            coordinator.note_sound_feedback(
                "dev-a", "fedcba9876543210-play-0002", _PUSH3_START
            )
            is False
        )
        assert triggers == []
        assert entity.state is None
    finally:
        event.GoogleFindMyRingEventEntity._trigger_event = original  # type: ignore[method-assign]


@pytest.mark.asyncio
async def test_ring_event_unique_id_suffix(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """The unique id is ``<domain>_<entry>_<subentry>_<device>_ring``.

    It differs from the unique ids of the buttons and the switch of the same
    device, so the platform adds entities without a collision.
    """
    _, entry, coordinator, added, _ = await _setup(stub_coordinator_factory)
    unique_ids = {entity.unique_id for entity, _ in added}
    assert unique_ids == {
        f"{DOMAIN}_{entry.entry_id}_{_SUBENTRY_ID}_{dev['id']}_ring" for dev in _DEVICES
    }
    assert all(uid.endswith("_ring") for uid in unique_ids)
    others = {
        f"{DOMAIN}_{entry.entry_id}_{_SUBENTRY_ID}_{dev['id']}_{suffix}"
        for dev in _DEVICES
        for suffix in (
            "play_sound",
            "stop_sound",
            "locate_device",
            "automatic_location_polling",
        )
    }
    assert not unique_ids & others


@pytest.mark.asyncio
async def test_ring_event_unsubscribes_on_remove(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """The subscription starts when the entity is added and ends on removal.

    Before ``async_added_to_hass`` nothing is subscribed. After removal the
    event is still produced (the bookkeeping does not know the entity) but no
    longer reaches the removed entity, and no callback is left behind.
    """
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SUBENTRY_ID: _tracker_subentry()})
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    entity = event.GoogleFindMyRingEventEntity(
        coordinator,
        dict(_DEVICES[0]),
        None,
        subentry_key=TRACKER_SUBENTRY_KEY,
        subentry_identifier=_SUBENTRY_ID,
    )
    entity.hass = hass
    subscribers = coordinator._ring_sessions()._subscribers
    assert subscribers.get("dev-a", []) == []

    await entity.async_added_to_hass()
    assert len(subscribers["dev-a"]) == 1
    spy = _spy(entity)

    await entity.async_remove()
    assert subscribers["dev-a"] == []

    _accepted_play(coordinator, "dev-a", _PLAY)
    assert coordinator.note_sound_feedback("dev-a", _PLAY, _PUSH3_START) is True
    assert spy == {"write": 0, "trigger": 0}
    assert entity.state is None


def test_event_is_a_tracker_feature_platform() -> None:
    """``event`` is one of the canonical tracker platforms (sorted), not a service one."""
    from homeassistant.const import Platform

    from custom_components.googlefindmy import PLATFORMS

    assert "event" in TRACKER_FEATURE_PLATFORMS
    assert list(TRACKER_FEATURE_PLATFORMS) == sorted(TRACKER_FEATURE_PLATFORMS)
    assert TRACKER_FEATURE_PLATFORMS == (
        "button",
        "device_tracker",
        "event",
        "number",
        "sensor",
        "switch",
    )
    assert "event" not in SERVICE_FEATURE_PLATFORMS
    assert Platform.EVENT in PLATFORMS


@pytest.mark.asyncio
async def test_existing_entry_without_event_feature_loads_the_platform(
    monkeypatch: pytest.MonkeyPatch,
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Stored features from before the update are rewritten at setup.

    ``async_setup_entry`` syncs the tracker subentry definition from
    ``TRACKER_FEATURE_PLATFORMS``; the subentry stored by an older version
    therefore carries ``event`` afterwards, and forwarding loads the platform.
    """
    from tests.test_hass_data_layout import _prepare_async_setup_entry_harness

    harness = _prepare_async_setup_entry_harness(
        monkeypatch, stub_coordinator_factory, asyncio.get_running_loop()
    )
    integration = harness.integration
    entry = harness.entry
    hass = harness.hass
    stored = (
        (
            "old-tracker",
            "tracker",
            TRACKER_SUBENTRY_KEY,
            ["button", "device_tracker", "sensor", "switch"],
        ),
        (
            "old-service",
            "service",
            SERVICE_SUBENTRY_KEY,
            list(SERVICE_FEATURE_PLATFORMS),
        ),
    )
    for subentry_id, subentry_type, key, features in stored:
        entry.subentries[subentry_id] = ConfigSubentry(
            data={"group_key": key, "features": features},
            subentry_type=subentry_type,
            title=key,
            subentry_id=subentry_id,
            unique_id=f"{entry.entry_id}-{key}",
        )
        hass.config_entries._registered_subentry_ids.add(subentry_id)
    harness.cache.values = {integration.username_string: "user@example.com"}

    assert await integration.async_setup(hass, {}) is True
    assert await integration.async_setup_entry(hass, entry) is True
    while pending := [task for task in hass._tasks if not task.done()]:
        await asyncio.gather(*pending, return_exceptions=True)

    subentries = {sub.subentry_id: sub for sub in entry.subentries.values()}
    assert "event" in subentries["old-tracker"].data["features"]
    assert "event" not in subentries["old-service"].data["features"]

    forwarded = {
        str(getattr(platform, "value", platform))
        for _entry, platforms in hass.config_entries.forward_calls
        for platform in platforms
    }
    assert "event" in forwarded


# ---------------------------------------------------------------------------
# Contract guards (R-15, AE-12, EE-62)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ring_event_other_device_and_unknown_ids_trigger_nothing(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """(R-15) An event of another device, an unknown ID or a repeat triggers nothing."""
    _, _, coordinator, added, _ = await _setup(stub_coordinator_factory)
    entities = _by_device(added)
    spy_a = _spy(entities["dev-a"])
    spy_b = _spy(entities["dev-b"])

    assert coordinator.note_sound_feedback("dev-a", _STOP, _PUSH3_STOP) is False
    assert coordinator.note_sound_feedback("dev-a", _PLAY, _PUSH3_START) is False
    assert spy_a == {"write": 0, "trigger": 0}

    _accepted_play(coordinator, "dev-b", "ffffeeeeddddcccc-play-0003")
    assert (
        coordinator.note_sound_feedback(
            "dev-b", "ffffeeeeddddcccc-play-0003", _PUSH3_START
        )
        is True
    )
    assert (
        coordinator.note_sound_feedback(
            "dev-b", "ffffeeeeddddcccc-play-0003", _PUSH3_START
        )
        is False
    )
    assert spy_a == {"write": 0, "trigger": 0}
    assert spy_b == {"write": 1, "trigger": 1}


def test_ring_event_module_has_no_timer_and_no_ringing_state() -> None:
    """(AE-12) The entity owns no timer and claims no "ringing" state."""
    tree = ast.parse(Path(event.__file__).read_text(encoding="utf-8"))
    names = {
        node.id if isinstance(node, ast.Name) else node.attr
        for node in ast.walk(tree)
        if isinstance(node, (ast.Name, ast.Attribute))
    }
    forbidden = {
        "async_call_later",
        "call_later",
        "async_track_point_in_time",
        "async_track_time_interval",
        "is_ringing",
        "is_on",
        "extra_state_attributes",
        "_attr_extra_state_attributes",
    }
    assert not names & forbidden
    defined = {
        node.name
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    # Final in Home Assistant's EventEntity (2025.9.1 and 2026.12, EE-62).
    assert not defined & {
        "state",
        "state_attributes",
        "capability_attributes",
        "async_internal_added_to_hass",
        "_async_write_ha_state",
    }


def test_event_stub_mirrors_the_real_event_platform_api() -> None:
    """The test stub's contract exists in the installed Home Assistant core.

    The suite replaces ``homeassistant.components.event`` with a stub; this
    reads the real sources of the installed core (the module moved to
    ``event/entity.py`` in 2026.12) and checks the names the integration uses:
    ``EventEntity._trigger_event(event_type, event_attributes)`` and
    ``_attr_event_types``, and ``Entity.async_on_remove``.
    """
    import homeassistant

    root = Path(homeassistant.__file__).resolve().parent
    candidates = [
        root / "components" / "event" / "entity.py",
        root / "components" / "event" / "__init__.py",
    ]
    classes: dict[str, ast.ClassDef] = {}
    for path in candidates:
        if path.exists():
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if isinstance(node, ast.ClassDef):
                    classes.setdefault(node.name, node)
    event_entity = classes["EventEntity"]
    methods = {
        node.name: node
        for node in event_entity.body
        if isinstance(node, ast.FunctionDef)
    }
    trigger_args = [arg.arg for arg in methods["_trigger_event"].args.args]
    assert trigger_args == ["self", "event_type", "event_attributes"]
    assert "_attr_event_types" in ast.unparse(event_entity)

    entity_tree = ast.parse(
        (root / "helpers" / "entity.py").read_text(encoding="utf-8")
    )
    entity_methods = {
        node.name
        for cls in ast.walk(entity_tree)
        if isinstance(cls, ast.ClassDef) and cls.name == "Entity"
        for node in cls.body
        if isinstance(node, ast.FunctionDef)
    }
    assert "async_on_remove" in entity_methods


# ---------------------------------------------------------------------------
# Setup paths shared with the switch platform
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("deferred", [False, True], ids=["direct", "deferred"])
async def test_recovery_recreates_a_missing_ring_event(
    stub_coordinator_factory: Callable[..., type[Any]],
    deferred: bool,
) -> None:
    """An entity missing from the entity registry is built and added again."""
    hass, entry, _, added, pending = await _setup(
        stub_coordinator_factory, recovery=True, deferred=deferred
    )
    assert {entity.unique_id for entity, _ in added} == {
        _uid(entry.entry_id, _SUBENTRY_ID, dev["id"]) for dev in _DEVICES
    }
    manager = entry.runtime_data.entity_recovery_manager
    hass.data["entity_registry"] = _registry(
        entry.entry_id, {_uid(entry.entry_id, _SUBENTRY_ID, "dev-a")}
    )
    before = len(added)

    await manager.async_recover_missing_entities()
    await asyncio.gather(*pending)

    assert [entity.unique_id for entity, _ in added[before:]] == [
        _uid(entry.entry_id, _SUBENTRY_ID, "dev-b")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ["empty", "absent"])
async def test_setup_without_subentries_uses_the_coordinator_fallback_scope(
    stub_coordinator_factory: Callable[..., type[Any]],
    way: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Without a subentry the entities live under the coordinator's tracker identifier."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({} if way == "empty" else None)
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, calls = _add_entities(hass, loop)

    with caplog.at_level(logging.DEBUG, logger=_LOGGER_NAME):
        error = await _run_setup(hass, entry, add_entities)
    await asyncio.gather(*pending)

    assert error is None
    fallback = f"stable:{TRACKER_SUBENTRY_KEY}"
    assert {(entity.unique_id, config) for entity, config in added} == {
        (_uid(entry.entry_id, fallback, dev["id"]), fallback) for dev in _DEVICES
    }
    assert calls == [len(_DEVICES)]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == [
        f"[{entry.entry_id}] event platform deferred because config_subentry_id "
        "is unavailable; metadata may be stale or Home Assistant has not finished "
        "registering subentries yet."
    ]


@pytest.mark.asyncio
async def test_signalled_subentry_type_falls_back_to_its_data(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """A signalled payload without ``subentry_type`` is typed by its ``data``.

    A service by ``data`` gets nothing; a payload whose data carries no string
    type, or no data at all, is untyped and processed.
    """
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SERVICE_ID: _service_subentry()})
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)
    assert added == []

    for payload in (
        _service_subentry(),
        SimpleNamespace(
            subentry_id="service-by-key", data={"subentry_type": "service"}
        ),
        SimpleNamespace(subentry_id="service-by-type", data={"type": "service"}),
    ):
        async_dispatcher_send(hass, _signal(entry), payload)
        await asyncio.gather(*pending)
    assert added == []
    assert calls == []

    for payload in (
        SimpleNamespace(subentry_id="untyped-number", data={"type": 7}),
        SimpleNamespace(subentry_id="untyped-nodata"),
    ):
        async_dispatcher_send(hass, _signal(entry), payload)
        await asyncio.gather(*pending)
    assert {(entity.unique_id, config) for entity, config in added} == {
        (_uid(entry.entry_id, identifier, dev["id"]), identifier)
        for identifier in ("untyped-number", "untyped-nodata")
        for dev in _DEVICES
    }
    assert calls == [len(_DEVICES), len(_DEVICES)]


@pytest.mark.asyncio
async def test_repeated_and_foreign_signals_add_no_entity_twice(
    stub_coordinator_factory: Callable[..., type[Any]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A known subentry signalled again adds nothing; a foreign id is skipped."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry(
        {_SUBENTRY_ID: _tracker_subentry(), _SERVICE_ID: _service_subentry()}
    )
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, calls = _add_entities(hass, loop)
    expected = {
        (_uid(entry.entry_id, _SUBENTRY_ID, dev["id"]), _SUBENTRY_ID)
        for dev in _DEVICES
    }

    with caplog.at_level(logging.DEBUG, logger=_LOGGER_NAME):
        assert await _run_setup(hass, entry, add_entities) is None
        await asyncio.gather(*pending)
        assert calls == [len(_DEVICES)]

        async_dispatcher_send(hass, _signal(entry), _SUBENTRY_ID)
        await asyncio.gather(*pending)
        assert calls == [len(_DEVICES)]

        async_dispatcher_send(hass, _signal(entry), _SERVICE_ID)
        await asyncio.gather(*pending)

    assert {(entity.unique_id, config) for entity, config in added} == expected
    assert calls == [len(_DEVICES), 0]
    assert (
        f"Event setup: skipping subentry '{_SERVICE_ID}' because the "
        "config_subentry_id is unknown"
    ) in [r.getMessage() for r in caplog.records]


@pytest.mark.asyncio
async def test_recovery_before_the_signal_expects_and_builds_nothing(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Deferred setup: until the signal arrives, the recovery has no scope."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SUBENTRY_ID: _tracker_subentry()})
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    manager = EntityRecoveryManager(hass, entry, coordinator)
    entry.runtime_data = SimpleNamespace(
        coordinator=coordinator,
        entity_recovery_manager=manager,
        subentry_manager=SimpleNamespace(managed_subentries=dict(entry.subentries)),
    )
    add_entities, added, pending, calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)
    assert added == []
    assert manager.expected_unique_ids_for_platform("event") == set()

    registration = manager._platforms["event"]
    probe = {
        _uid(entry.entry_id, identifier, dev["id"])
        for identifier in (TRACKER_SUBENTRY_KEY, _SUBENTRY_ID)
        for dev in _DEVICES
    }
    assert registration.entity_factory(probe) == []
    assert registration.entity_factory(set()) == []
    stray = event.GoogleFindMyRingEventEntity(
        coordinator,
        dict(_DEVICES[0]),
        None,
        subentry_key=TRACKER_SUBENTRY_KEY,
        subentry_identifier=_SUBENTRY_ID,
    )
    registration.add_entities([stray])
    hass.data["entity_registry"] = _registry(entry.entry_id, set())
    await manager.async_recover_missing_entities()
    await asyncio.gather(*pending)
    assert added == []
    assert calls == [0]

    async_dispatcher_send(hass, _signal(entry), _SUBENTRY_ID)
    await asyncio.gather(*pending)
    assert manager.expected_unique_ids_for_platform("event") == {
        _uid(entry.entry_id, _SUBENTRY_ID, dev["id"]) for dev in _DEVICES
    }


@pytest.mark.asyncio
async def test_recovery_expects_nothing_for_an_entry_without_id(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """With an empty ``entry_id`` the recovery expects and builds nothing."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SUBENTRY_ID: _tracker_subentry()}, entry_id="placeholder")
    entry.entry_id = ""
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    manager = EntityRecoveryManager(hass, entry, coordinator)
    entry.runtime_data = SimpleNamespace(
        coordinator=coordinator, entity_recovery_manager=manager
    )
    add_entities, added, pending, _calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)

    assert {entity.unique_id for entity, _ in added} == {
        f"{DOMAIN}_{_SUBENTRY_ID}_{dev['id']}_ring" for dev in _DEVICES
    }
    assert manager.expected_unique_ids_for_platform("event") == set()
    registration = manager._platforms["event"]
    probe = {_uid("", _SUBENTRY_ID, dev["id"]) for dev in _DEVICES} | {
        entity.unique_id for entity, _ in added
    }
    assert registration.entity_factory(probe) == []


@pytest.mark.asyncio
async def test_listener_adds_only_devices_new_to_the_scope(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """The coordinator listener adds an entity for a new tracker, none for known ones or a phone."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SUBENTRY_ID: _tracker_subentry()})
    coordinator = _coordinator(
        stub_coordinator_factory, hass, entry, devices=[dict(dev) for dev in _DEVICES]
    )
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)
    assert calls == [len(_DEVICES)]
    assert coordinator._listeners, "setup registers the listener on the coordinator"

    for listener in list(coordinator._listeners):
        listener()
    await asyncio.gather(*pending)
    assert calls == [len(_DEVICES)]

    coordinator.data.append(dict(_PHONE))
    coordinator.data.append({"id": "dev-c", "name": "Bike"})
    for listener in list(coordinator._listeners):
        listener()
    await asyncio.gather(*pending)
    assert calls == [len(_DEVICES), 1]
    assert [
        (entity.unique_id, config) for entity, config in added[len(_DEVICES) :]
    ] == [(_uid(entry.entry_id, _SUBENTRY_ID, "dev-c"), _SUBENTRY_ID)]


@pytest.mark.asyncio
async def test_recovery_keeps_the_first_tracker_scope_with_two_subentries(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """With two tracker subentries the recovery stays on the first scope."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry(
        {_SUBENTRY_ID: _tracker_subentry(), _SECOND_ID: _tracker_subentry(_SECOND_ID)}
    )
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    manager = EntityRecoveryManager(hass, entry, coordinator)
    entry.runtime_data = SimpleNamespace(
        coordinator=coordinator, entity_recovery_manager=manager
    )
    add_entities, added, pending, _calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)

    first = {_uid(entry.entry_id, _SUBENTRY_ID, dev["id"]) for dev in _DEVICES}
    second = {_uid(entry.entry_id, _SECOND_ID, dev["id"]) for dev in _DEVICES}
    assert {(entity.unique_id, config) for entity, config in added} == {
        (unique_id, _SUBENTRY_ID) for unique_id in first
    } | {(unique_id, _SECOND_ID) for unique_id in second}
    assert manager.expected_unique_ids_for_platform("event") == first

    hass.data["entity_registry"] = _registry(entry.entry_id, set())
    before = len(added)
    await manager.async_recover_missing_entities()
    await asyncio.gather(*pending)
    assert {(entity.unique_id, config) for entity, config in added[before:]} == {
        (unique_id, _SUBENTRY_ID) for unique_id in first
    }


def _metadata(key: str, config_subentry_id: str, *features: str) -> SubentryMetadata:
    return SubentryMetadata(
        key=key,
        config_subentry_id=config_subentry_id,
        features=tuple(features),
        title=None,
        poll_intervals={},
        filters={},
        feature_flags={},
        visible_device_ids=(),
        enabled_device_ids=(),
    )


@pytest.mark.asyncio
async def test_coordinator_metadata_provides_the_tracker_scopes(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Without entry subentries the coordinator's metadata with ``event`` names the scopes."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({})
    by_key = {"fleet": [dict(_DEVICES[0])], "other": [dict(_DEVICES[1])]}
    coordinator = _coordinator(
        stub_coordinator_factory,
        hass,
        entry,
        snapshot_callback=lambda key, _feature: list(by_key.get(key or "", [])),
    )
    coordinator._subentry_metadata = {
        "fleet": _metadata("fleet", "cfg-fleet", "event"),
        "other": _metadata("other", "cfg-other", "switch"),
    }
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)

    assert {(entity.unique_id, config) for entity, config in added} == {
        (_uid(entry.entry_id, "cfg-fleet", _DEVICES[0]["id"]), "cfg-fleet")
    }
    assert calls == [1]


@pytest.mark.asyncio
async def test_subentry_without_id_or_data_leaves_the_fallback_scope(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """A tracker subentry without id and data yields no scope; the fallback applies."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({"odd": SimpleNamespace(subentry_type="tracker", data=None)})
    coordinator = _coordinator(stub_coordinator_factory, hass, entry)
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, _calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)

    fallback = f"stable:{TRACKER_SUBENTRY_KEY}"
    assert {(entity.unique_id, config) for entity, config in added} == {
        (_uid(entry.entry_id, fallback, dev["id"]), fallback) for dev in _DEVICES
    }


@pytest.mark.asyncio
async def test_tracker_subentry_without_the_event_feature_gets_no_entity(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Only a tracker subentry whose features include ``event`` makes a scope."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry(
        {
            "fleet-subentry": _tracker_subentry("fleet-subentry", group_key="fleet"),
            "fleet-b-subentry": _tracker_subentry(
                "fleet-b-subentry", group_key="fleet-b", features=("switch",)
            ),
        }
    )
    by_key = {"fleet": [dict(_DEVICES[0])], "fleet-b": [dict(_DEVICES[1])]}
    coordinator = _coordinator(
        stub_coordinator_factory,
        hass,
        entry,
        snapshot_callback=lambda key, _feature: list(by_key.get(key or "", [])),
    )
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, _calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)

    assert {(entity.unique_id, config) for entity, config in added} == {
        (
            _uid(entry.entry_id, "fleet-subentry", _DEVICES[0]["id"]),
            "fleet-subentry",
        )
    }


@pytest.mark.asyncio
async def test_hidden_device_gets_no_entity_and_a_failing_check_hides_nothing(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Setup skips a hidden device (ignored ones are hidden) and keeps one whose check raises."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SUBENTRY_ID: _tracker_subentry()})
    devices = [
        {"id": "dev-a", "name": "Keys"},
        {"id": "dev-b", "name": "Backpack"},
        {"id": "dev-c", "name": "Bike"},
    ]
    coordinator = _coordinator(
        stub_coordinator_factory,
        hass,
        entry,
        devices=devices,
        hidden=frozenset({"dev-b"}),
        failing=frozenset({"dev-c"}),
    )
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, _calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)

    assert {entity.unique_id for entity, _ in added} == {
        _uid(entry.entry_id, _SUBENTRY_ID, dev_id) for dev_id in ("dev-a", "dev-c")
    }


@pytest.mark.asyncio
async def test_devices_without_a_string_id_get_no_entity(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Rows without a non-empty string ``id`` are skipped; a row without name never shows its id."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SUBENTRY_ID: _tracker_subentry()})
    devices: list[dict[str, Any]] = [
        {"id": "dev-a", "name": "Keys"},
        {"name": "no id"},
        {"id": 5, "name": "number"},
        {"id": "", "name": "empty"},
        {"id": "dev-d"},
    ]
    coordinator = _coordinator(stub_coordinator_factory, hass, entry, devices=devices)
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)

    assert {entity.unique_id for entity, _ in added} == {
        _uid(entry.entry_id, _SUBENTRY_ID, dev_id) for dev_id in ("dev-a", "dev-d")
    }
    assert calls == [2]
    assert {entity.device_label() for entity, _ in added} == {
        "Keys",
        "Google Find My Device",
    }


@pytest.mark.asyncio
async def test_device_with_only_blank_fields_gets_an_entity_without_a_name(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """A whitespace ``id`` passes the id check but yields no derived label."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _entry({_SUBENTRY_ID: _tracker_subentry()})
    devices: list[dict[str, Any]] = [
        {"id": "dev-a", "name": "Keys"},
        {"id": "   ", "name": " ", "device_id": "\t"},
    ]
    coordinator = _coordinator(stub_coordinator_factory, hass, entry, devices=devices)
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending, calls = _add_entities(hass, loop)

    assert await _run_setup(hass, entry, add_entities) is None
    await asyncio.gather(*pending)

    assert calls == [2]
    by_serial = {
        vars(entity.device_info)["serial_number"]: entity for entity, _ in added
    }
    assert set(by_serial) == {"dev-a", "   "}
    assert vars(by_serial["dev-a"].device_info)["name"] == "Keys"
    assert "name" not in vars(by_serial["   "].device_info)


@pytest.mark.asyncio
async def test_unload_with_event_platform_and_no_tracker(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Setup without trackers adds nothing; every unload callback runs."""
    _, entry, _, added, _ = await _setup(stub_coordinator_factory, devices=[])
    assert added == []
    assert entry._unload_callbacks
    for unload in entry._unload_callbacks:
        unload()
