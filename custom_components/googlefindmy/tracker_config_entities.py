# custom_components/googlefindmy/tracker_config_entities.py
"""Shared setup of the per-tracker configuration entities.

The automatic polling switch and the poll interval number are both one CONFIG
entity per visible tracker on the tracker's device. Their platforms differ only
in the entity class, the unique-id suffix, the feature name in the subentry and
the recovery registration; everything else, the scope resolution, the deferral
until the subentry signal, the listener for new devices and the recovery
callbacks, is this one function.

The caller passes its own logger and log prefix, so the records keep the
logger name and wording of the platform that set them up.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol, cast

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import EntityRecoveryManager
from .const import DOMAIN, SUBENTRY_TYPE_TRACKER, TRACKER_SUBENTRY_KEY
from .entity import (
    ensure_config_subentry_id,
    ensure_dispatcher_dependencies,
    resolve_coordinator,
    schedule_add_entities,
)
from .ha_typing import callback

if TYPE_CHECKING:
    # Annotation only: a module-level binding would make this module one more
    # holder of the coordinator class (tests/test_guard_coordinator_identity.py).
    from .coordinator import GoogleFindMyCoordinator

    # Annotation only as well: the factory type appears in signatures alone, so
    # the runtime never builds the class and its stub body never runs.
    class TrackerEntityFactory[EntityT](Protocol):
        """Build one configuration entity for ``device`` in a tracker scope."""

        def __call__(
            self,
            coordinator: GoogleFindMyCoordinator,
            device: dict[str, Any],
            fallback_label: str | None,
            *,
            subentry_key: str,
            subentry_identifier: str,
        ) -> EntityT: ...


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


def derive_device_label(device: Mapping[str, Any]) -> str | None:
    """Return a stable device label without mutating the coordinator snapshot."""

    for candidate in (device.get("name"), device.get("device_id"), device.get("id")):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return None


async def async_setup_tracker_config_entities[EntityT](
    hass: HomeAssistant,
    config_entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
    *,
    config_subentry_id: str | None,
    feature: str,
    unique_id_suffix: str,
    entity_factory: TrackerEntityFactory[EntityT],
    register_recovery: Callable[[EntityRecoveryManager], Callable[..., None]],
    logger: logging.Logger,
    log_owner: str,
) -> None:
    """Set up one configuration entity per visible tracker for ``feature``."""
    logger.debug(
        "%s invoked for entry=%s config_subentry_id=%s",
        log_owner,
        getattr(config_entry, "entry_id", None),
        config_subentry_id,
    )
    coordinator = resolve_coordinator(config_entry)
    ensure_dispatcher_dependencies(hass)
    if getattr(coordinator, "config_entry", None) is None:
        coordinator.config_entry = config_entry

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
                if feature not in getattr(meta, "features", ()):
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
                if feature not in subentry_features:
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

    added_unique_ids: set[str] = set()
    primary_scope: _TrackerScope | None = None
    primary_scheduler: Callable[[Iterable[EntityT], bool], None] | None = None

    def _add_scope(scope: _TrackerScope, forwarded_config_id: str | None) -> None:
        nonlocal primary_scope, primary_scheduler

        tracker_ids = _known_tracker_ids()
        sanitized_config_id = ensure_config_subentry_id(
            config_entry,
            feature,
            scope.config_subentry_id or forwarded_config_id,
            known_ids=tracker_ids,
        )
        if sanitized_config_id is None:
            if tracker_ids:
                logger.debug(
                    "%s: skipping subentry '%s' because the config_subentry_id is unknown",
                    log_owner,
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
            new_entities: Iterable[EntityT], update_before_add: bool = True
        ) -> None:
            schedule_add_entities(
                coordinator.hass,
                async_add_entities,
                entities=cast(Iterable[Any], new_entities),
                update_before_add=update_before_add,
                config_subentry_id=sanitized_config_id,
                log_owner=log_owner,
                logger=logger,
            )

        if primary_scope is None:
            primary_scope = scope
        if primary_scheduler is None:
            primary_scheduler = _schedule

        known_device_ids: set[str] = set()

        def _build_entities(devices: Iterable[dict[str, Any]]) -> list[EntityT]:
            entities: list[EntityT] = []
            for device in devices:
                dev_id = device.get("id") if isinstance(device, Mapping) else None
                if not isinstance(dev_id, str) or not dev_id:
                    continue
                if dev_id in known_device_ids:
                    continue
                if not _is_visible(scope.subentry_key, dev_id):
                    logger.debug(
                        "%s: skipping hidden device id %s for subentry %s",
                        log_owner,
                        dev_id,
                        scope.subentry_key,
                    )
                    continue
                entity = entity_factory(
                    coordinator,
                    device,
                    derive_device_label(device),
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
        logger.debug(
            "%s: deferring subentry processing until dispatcher signal for entry %s",
            log_owner,
            getattr(config_entry, "entry_id", None),
        )
        schedule_add_entities(
            coordinator.hass,
            async_add_entities,
            entities=[],
            update_before_add=False,
            log_owner=log_owner,
            logger=logger,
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
        return f"{DOMAIN}_{entry_id}_{identifier}_{dev_id}_{unique_id_suffix}"

    def _recovery_devices(subentry_key: str) -> list[dict[str, Any]]:
        return [
            device
            for device in coordinator.get_subentry_snapshot(subentry_key)
            if isinstance(device, Mapping)
            and isinstance(device.get("id"), str)
            and device.get("id")
            and _is_visible(subentry_key, device["id"])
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

    def _build_missing(missing: set[str]) -> list[EntityT]:
        identifier, subentry_key = _recovery_scope()
        if not missing or not isinstance(entry_id, str) or not entry_id:
            return []
        if not isinstance(identifier, str) or not identifier:
            return []
        return [
            entity_factory(
                coordinator,
                device,
                derive_device_label(device),
                subentry_key=subentry_key,
                subentry_identifier=identifier,
            )
            for device in _recovery_devices(subentry_key)
            if _recovery_unique_id(identifier, device["id"]) in missing
        ]

    def _recovery_add_entities(
        new_entities: Iterable[EntityT], update_before_add: bool = True
    ) -> None:
        if primary_scheduler is None:
            return
        primary_scheduler(new_entities, update_before_add)

    register_recovery(recovery_manager)(
        expected_unique_ids=_expected_unique_ids,
        entity_factory=_build_missing,
        add_entities=_recovery_add_entities,
    )
