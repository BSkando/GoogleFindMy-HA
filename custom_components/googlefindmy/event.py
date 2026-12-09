# custom_components/googlefindmy/event.py
"""Event entities for Google Find My tracker subentries.

One event entity per tracker: **Ring**. It reports what Home Assistant
measures about a sound request of its own, and nothing else:

* ``ring_start_confirmed``: push 3 confirmed that the tracker started ringing
  for one of our own play requests.
* ``stop_reached_tracker``: push 3 reported that one of our own stop requests
  arrived at the tracker.

Design notes
------------
* Events, not state (IRR-CA-RING-EVENTS-NOT-STATE): Home Assistant cannot see
  a ring started elsewhere, and no push says that a ring ended. The entity
  therefore claims neither "ringing" nor "silent". Its state is the time of
  the last event, which the ``event`` platform keeps and restores by itself.
* An event type is triggered only when its meaning holds for every event sent
  under that name. A new type needs a measured push that carries it first.
* The event is triggered synchronously from the coordinator's ring
  bookkeeping, before ``note_sound_feedback`` returns. There is no timer.
* Attributes: ``request_id`` (first eight characters of our own request ID),
  plus ``seconds_since_accepted`` for a start (only when the play was
  accepted) or ``seconds_since_sent`` for a stop.
* A restart or reload creates no event: the bookkeeping starts empty.
* Phone rows listed without a canonical ID (``is_phone_id``) get no entity:
  their pushes take the phone path and never reach the ring bookkeeping.
* Availability is not tied to presence: a stop push can arrive for an absent
  tracker, so the entity stays available while the coordinator knows it.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, Final, NamedTuple, cast

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import EntityRecoveryManager
from .const import DOMAIN, SUBENTRY_TYPE_TRACKER, TRACKER_SUBENTRY_KEY
from .entity import (
    GoogleFindMyDeviceEntity,
    ensure_config_subentry_id,
    ensure_dispatcher_dependencies,
    resolve_coordinator,
    schedule_add_entities,
)
from .ha_typing import EventEntity, callback
from .phone_identity import is_phone_id

if TYPE_CHECKING:
    # Annotation only: a module-level binding would make this module one more
    # holder of the coordinator class (tests/test_guard_coordinator_identity.py).
    from .coordinator import GoogleFindMyCoordinator
    from .coordinator.ring_sessions import RingEvent

_LOGGER = logging.getLogger(__name__)

# The entity sends nothing; Home Assistant may update all of them in parallel.
PARALLEL_UPDATES = 0

_FEATURE = "event"
RING_KEY: Final = "ring"
RING_START_CONFIRMED: Final = "ring_start_confirmed"
STOP_REACHED_TRACKER: Final = "stop_reached_tracker"
RING_EVENT_TYPES: Final[tuple[str, ...]] = (RING_START_CONFIRMED, STOP_REACHED_TRACKER)
ATTR_REQUEST_ID: Final = "request_id"
ATTR_SECONDS_SINCE_ACCEPTED: Final = "seconds_since_accepted"
ATTR_SECONDS_SINCE_SENT: Final = "seconds_since_sent"


class _TrackerScope(NamedTuple):
    """Resolved tracker subentry scope for entity creation."""

    subentry_key: str
    config_subentry_id: str | None
    identifier: str


def _subentry_type(subentry: Any | None) -> str | None:
    """Return the declared subentry type for dispatcher filtering."""

    if subentry is None or isinstance(subentry, str):
        return None

    declared_type = getattr(subentry, "subentry_type", None)
    if isinstance(declared_type, str):
        return declared_type

    data = getattr(subentry, "data", None)
    if isinstance(data, Mapping):
        fallback_type = data.get("subentry_type") or data.get("type")
        if isinstance(fallback_type, str):
            return fallback_type
    return None


def _derive_device_label(device: Mapping[str, Any]) -> str | None:
    """Return a stable device label without mutating the coordinator snapshot."""

    for candidate in (device.get("name"), device.get("device_id"), device.get("id")):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return None


async def async_setup_entry(
    hass: HomeAssistant,
    config_entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
    *,
    config_subentry_id: str | None = None,
) -> None:
    """Set up the per-tracker ring event entities."""
    _LOGGER.debug(
        "Event setup invoked for entry=%s config_subentry_id=%s",
        getattr(config_entry, "entry_id", None),
        config_subentry_id,
    )
    coordinator = resolve_coordinator(config_entry)
    ensure_dispatcher_dependencies(hass)

    def _known_tracker_ids() -> set[str]:
        ids: set[str] = set()
        sources: list[Iterable[Any]] = []
        subentries = getattr(config_entry, "subentries", None)
        if isinstance(subentries, Mapping):
            sources.append(subentries.values())
        runtime_data = getattr(config_entry, "runtime_data", None)
        manager = getattr(runtime_data, "subentry_manager", None)
        managed = getattr(manager, "managed_subentries", None)
        if isinstance(managed, Mapping):
            sources.append(managed.values())
        for source in sources:
            for subentry in source:
                if _subentry_type(subentry) != SUBENTRY_TYPE_TRACKER:
                    continue
                candidate = getattr(subentry, "subentry_id", None) or getattr(
                    subentry, "entry_id", None
                )
                if isinstance(candidate, str) and candidate:
                    ids.add(candidate)
        return ids

    def _collect_tracker_scopes(
        hint_subentry_id: str | None = None,
        forwarded_config_id: str | None = None,
    ) -> list[_TrackerScope]:
        scopes: dict[str, _TrackerScope] = {}

        subentry_metas = getattr(coordinator, "_subentry_metadata", None)
        if isinstance(subentry_metas, Mapping):
            for key, meta in subentry_metas.items():
                if _FEATURE not in getattr(meta, "features", ()):
                    continue
                stable_identifier = getattr(meta, "stable_identifier", None)
                identifier = (
                    stable_identifier()
                    if callable(stable_identifier)
                    else None
                    or getattr(meta, "config_subentry_id", None)
                    or coordinator.stable_subentry_identifier(key=key)
                )
                scopes[identifier] = _TrackerScope(
                    key, getattr(meta, "config_subentry_id", None), identifier
                )

        subentries = getattr(config_entry, "subentries", None)
        if isinstance(subentries, Mapping):
            for subentry in subentries.values():
                data = getattr(subentry, "data", {})
                group_key = TRACKER_SUBENTRY_KEY
                subentry_features: Iterable[Any] = ()
                if isinstance(data, Mapping):
                    group_key = data.get("group_key", group_key)
                    subentry_features = data.get("features", ())
                if _FEATURE not in subentry_features:
                    continue
                config_id = getattr(subentry, "subentry_id", None) or getattr(
                    subentry, "entry_id", None
                )
                identifier = (
                    config_id
                    or coordinator.stable_subentry_identifier(key=group_key)
                    or TRACKER_SUBENTRY_KEY
                )
                scopes.setdefault(
                    identifier,
                    _TrackerScope(
                        group_key or TRACKER_SUBENTRY_KEY, config_id, identifier
                    ),
                )

        if hint_subentry_id:
            scopes.setdefault(
                hint_subentry_id,
                _TrackerScope(
                    TRACKER_SUBENTRY_KEY,
                    forwarded_config_id or hint_subentry_id,
                    hint_subentry_id,
                ),
            )

        if scopes:
            return list(scopes.values())

        fallback_identifier = coordinator.stable_subentry_identifier(
            key=TRACKER_SUBENTRY_KEY
        )
        return [
            _TrackerScope(
                TRACKER_SUBENTRY_KEY, forwarded_config_id, fallback_identifier
            )
        ]

    def _is_visible(subentry_key: str, device_id: str) -> bool:
        try:
            return bool(
                coordinator.is_device_visible_in_subentry(subentry_key, device_id)
            )
        except Exception:  # a failing visibility check hides nothing
            return True

    def _is_tracker_row(subentry_key: str, device_id: str) -> bool:
        """Return True for a visible tracker row; phone rows never get the entity."""
        return not is_phone_id(device_id) and _is_visible(subentry_key, device_id)

    added_unique_ids: set[str] = set()
    primary_scope: _TrackerScope | None = None
    primary_scheduler: Callable[[Iterable[EventEntity], bool], None] | None = None

    def _add_scope(scope: _TrackerScope, forwarded_config_id: str | None) -> None:
        nonlocal primary_scope, primary_scheduler

        tracker_ids = _known_tracker_ids()
        sanitized_config_id = ensure_config_subentry_id(
            config_entry,
            _FEATURE,
            scope.config_subentry_id or forwarded_config_id,
            known_ids=tracker_ids,
        )
        if sanitized_config_id is None:
            if tracker_ids:
                _LOGGER.debug(
                    "Event setup: skipping subentry '%s' because the config_subentry_id is unknown",
                    forwarded_config_id
                    or scope.config_subentry_id
                    or scope.subentry_key,
                )
                return
            sanitized_config_id = (
                scope.identifier or forwarded_config_id or scope.subentry_key
            )

        tracker_identifier = (
            scope.identifier or sanitized_config_id or scope.subentry_key
        )

        def _schedule(
            new_entities: Iterable[EventEntity], update_before_add: bool = True
        ) -> None:
            schedule_add_entities(
                coordinator.hass,
                async_add_entities,
                entities=new_entities,
                update_before_add=update_before_add,
                config_subentry_id=sanitized_config_id,
                log_owner="Event setup",
                logger=_LOGGER,
            )

        if primary_scope is None:
            primary_scope = scope
        if primary_scheduler is None:
            primary_scheduler = _schedule

        known_device_ids: set[str] = set()

        def _build_entities(devices: Iterable[dict[str, Any]]) -> list[EventEntity]:
            entities: list[EventEntity] = []
            for device in devices:
                dev_id = device.get("id") if isinstance(device, Mapping) else None
                if not isinstance(dev_id, str) or not dev_id:
                    continue
                if dev_id in known_device_ids:
                    continue
                if not _is_tracker_row(scope.subentry_key, dev_id):
                    _LOGGER.debug(
                        "Event setup: skipping hidden or phone device id %s for subentry %s",
                        dev_id,
                        scope.subentry_key,
                    )
                    continue
                entity = GoogleFindMyRingEventEntity(
                    coordinator,
                    device,
                    _derive_device_label(device),
                    subentry_key=scope.subentry_key,
                    subentry_identifier=tracker_identifier,
                )
                # Set in ``__init__`` from ``build_unique_id``, which returns ``str``.
                unique_id = cast(str, getattr(entity, "unique_id", None))
                if unique_id in added_unique_ids:
                    continue
                added_unique_ids.add(unique_id)
                entities.append(entity)
                known_device_ids.add(dev_id)
            return entities

        _schedule(
            _build_entities(coordinator.get_subentry_snapshot(scope.subentry_key)),
            True,
        )

        @callback
        def _add_new_devices() -> None:
            new_entities = _build_entities(
                coordinator.get_subentry_snapshot(scope.subentry_key)
            )
            if new_entities:
                _schedule(new_entities, True)

        config_entry.async_on_unload(coordinator.async_add_listener(_add_new_devices))

    seen_subentries: set[str | None] = set()

    @callback
    def async_add_subentry(subentry: Any | None = None) -> None:
        if isinstance(subentry, str):
            subentry_identifier: str | None = subentry
        else:
            subentry_identifier = getattr(subentry, "subentry_id", None) or getattr(
                subentry, "entry_id", None
            )
        subentry_type = _subentry_type(subentry)
        if subentry_type is not None and subentry_type != SUBENTRY_TYPE_TRACKER:
            return
        if subentry_identifier in seen_subentries:
            return
        seen_subentries.add(subentry_identifier)
        for scope in _collect_tracker_scopes(
            subentry_identifier, forwarded_config_id=subentry_identifier
        ):
            _add_scope(scope, subentry_identifier)

    runtime_data = getattr(config_entry, "runtime_data", None)
    subentry_manager = getattr(runtime_data, "subentry_manager", None)
    managed_subentries = getattr(subentry_manager, "managed_subentries", None)
    known_subentries: Iterable[Any] = ()
    if isinstance(managed_subentries, Mapping) and managed_subentries:
        known_subentries = managed_subentries.values()
    elif (
        isinstance(getattr(config_entry, "subentries", None), Mapping)
        and config_entry.subentries
    ):
        known_subentries = config_entry.subentries.values()

    if config_subentry_id is None and known_subentries and subentry_manager is not None:
        _LOGGER.debug(
            "Event setup: deferring subentry processing until dispatcher signal for entry %s",
            getattr(config_entry, "entry_id", None),
        )
        schedule_add_entities(
            coordinator.hass,
            async_add_entities,
            entities=[],
            update_before_add=False,
            log_owner="Event setup",
            logger=_LOGGER,
        )
    elif known_subentries:
        for managed_subentry in known_subentries:
            async_add_subentry(managed_subentry)
    else:
        async_add_subentry(config_subentry_id)

    config_entry.async_on_unload(
        async_dispatcher_connect(
            hass,
            f"{DOMAIN}_subentry_setup_{config_entry.entry_id}",
            async_add_subentry,
        )
    )

    recovery_manager = getattr(runtime_data, "entity_recovery_manager", None)
    if not isinstance(recovery_manager, EntityRecoveryManager):
        return

    entry_id = getattr(config_entry, "entry_id", None)

    def _recovery_scope() -> tuple[str | None, str]:
        # Read the scope on each call: with a subentry manager the setup defers
        # ``_add_scope`` until the dispatcher signal, so ``primary_scope`` is
        # still unset when the callbacks are registered below.
        scope = primary_scope
        if scope is None:
            return None, TRACKER_SUBENTRY_KEY
        return scope.identifier, scope.subentry_key

    def _recovery_unique_id(identifier: str, dev_id: str) -> str:
        return f"{DOMAIN}_{entry_id}_{identifier}_{dev_id}_{RING_KEY}"

    def _recovery_devices(subentry_key: str) -> list[dict[str, Any]]:
        return [
            device
            for device in coordinator.get_subentry_snapshot(subentry_key)
            if isinstance(device, Mapping)
            and isinstance(device.get("id"), str)
            and device.get("id")
            and _is_tracker_row(subentry_key, device["id"])
        ]

    def _expected_unique_ids() -> set[str]:
        identifier, subentry_key = _recovery_scope()
        if not isinstance(entry_id, str) or not entry_id:
            return set()
        if not isinstance(identifier, str) or not identifier:
            return set()
        return {
            _recovery_unique_id(identifier, device["id"])
            for device in _recovery_devices(subentry_key)
        }

    def _build_missing(missing: set[str]) -> list[EventEntity]:
        identifier, subentry_key = _recovery_scope()
        if not missing or not isinstance(entry_id, str) or not entry_id:
            return []
        if not isinstance(identifier, str) or not identifier:
            return []
        return [
            GoogleFindMyRingEventEntity(
                coordinator,
                device,
                _derive_device_label(device),
                subentry_key=subentry_key,
                subentry_identifier=identifier,
            )
            for device in _recovery_devices(subentry_key)
            if _recovery_unique_id(identifier, device["id"]) in missing
        ]

    def _recovery_add_entities(
        new_entities: Iterable[EventEntity], update_before_add: bool = True
    ) -> None:
        if primary_scheduler is None:
            return
        primary_scheduler(new_entities, update_before_add)

    recovery_manager.register_event_platform(
        expected_unique_ids=_expected_unique_ids,
        entity_factory=_build_missing,
        add_entities=_recovery_add_entities,
    )


class GoogleFindMyRingEventEntity(GoogleFindMyDeviceEntity, EventEntity):
    """Report measured ring events of our own sound requests for one tracker."""

    _attr_translation_key = RING_KEY
    _attr_event_types = list(RING_EVENT_TYPES)
    _attr_entity_registry_enabled_default = True
    _attr_has_entity_name = True
    _attr_should_poll = False

    def __init__(
        self,
        coordinator: GoogleFindMyCoordinator,
        device: dict[str, Any],
        fallback_label: str | None,
        *,
        subentry_key: str,
        subentry_identifier: str,
    ) -> None:
        super().__init__(
            coordinator,
            device,
            subentry_key=subentry_key,
            subentry_identifier=subentry_identifier,
            fallback_label=fallback_label,
        )
        self._attr_unique_id = self.build_unique_id(
            DOMAIN,
            self.entry_id,
            subentry_identifier,
            self.device_id,
            RING_KEY,
            separator="_",
        )

    @property
    def available(self) -> bool:
        """Available while the tracker is known, present or not."""
        return self.coordinator_has_device()

    async def async_added_to_hass(self) -> None:
        """Subscribe to the ring events of this tracker until removal."""
        await super().async_added_to_hass()
        self.async_on_remove(
            self.coordinator.subscribe_ring_events(
                self.device_id, self._handle_ring_event
            )
        )

    @callback
    def _handle_ring_event(self, event: RingEvent) -> None:
        """Trigger the event with the R-15 attributes and write the state."""
        attributes: dict[str, Any] = {ATTR_REQUEST_ID: event.request_id}
        if event.kind == RING_START_CONFIRMED:
            latency_key = ATTR_SECONDS_SINCE_ACCEPTED
            latency = event.seconds_since_accepted
        else:
            latency_key = ATTR_SECONDS_SINCE_SENT
            latency = event.seconds_since_sent
        if latency is not None:
            attributes[latency_key] = latency
        self._trigger_event(event.kind, attributes)
        self.async_write_ha_state()

    @callback
    def _handle_coordinator_update(self) -> None:
        """Refresh device metadata; a coordinator update never triggers an event."""
        self.refresh_device_label_from_coordinator(log_prefix="RingEvent")
        self.async_write_ha_state()
