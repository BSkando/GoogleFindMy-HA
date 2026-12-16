# tests/test_coordinator_device_registry.py
# ruff: noqa: PLR0913, PLR0912, PLR0915
"""Regression tests for coordinator device registry linkage."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast

import pytest
from homeassistant.config_entries import ConfigSubentry
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er

from custom_components.googlefindmy import (
    _async_relink_button_devices,
    _async_relink_subentry_entities,
)
from custom_components.googlefindmy.const import (
    DOMAIN,
    INTEGRATION_VERSION,
    SERVICE_DEVICE_MANUFACTURER,
    SERVICE_DEVICE_MODEL,
    SERVICE_DEVICE_TRANSLATION_KEY,
    SERVICE_SUBENTRY_KEY,
    SUBENTRY_TYPE_HUB,
    SUBENTRY_TYPE_SERVICE,
    SUBENTRY_TYPE_TRACKER,
    TRACKER_SUBENTRY_KEY,
    service_device_identifier,
)
from custom_components.googlefindmy.coordinator import (
    GoogleFindMyCoordinator,
    SubentryMetadata,
)
from custom_components.googlefindmy.entity import GoogleFindMyDeviceEntity
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder
from tests.helpers import fastpair_wire, service_device_stub
from tests.helpers.single_owner_device_registry import SingleOwnerDeviceRegistry


def _stable_subentry_id(entry_id: str, key: str) -> str:
    """Return deterministic config_subentry identifiers for tests."""

    return f"{entry_id}-{key}-subentry"


def _service_subentry_identifier(entry: SimpleNamespace) -> tuple[str, str]:
    """Build the service-device config-subentry identifier tuple for assertions."""

    return (DOMAIN, f"{entry.entry_id}:{entry.service_subentry_id}:service")


class _FakeDeviceEntry:
    """Minimal stand-in for Home Assistant's DeviceEntry."""

    _counter = 0

    def __init__(
        self,
        *,
        identifiers: Iterable[tuple[str, str]],
        config_entry_id: str,
        name: str | None,
        via_device_id: str | None = None,
        via_device: tuple[str, str] | None = None,
        manufacturer: str | None = None,
        model: str | None = None,
        sw_version: str | None = None,
        entry_type: Any | None = None,
        configuration_url: str | None = None,
        translation_key: str | None = None,
        translation_placeholders: dict[str, str] | None = None,
        config_subentry_id: str | None = None,
    ) -> None:
        self.identifiers: set[tuple[str, str]] = set(identifiers)
        self.config_entries = {config_entry_id}
        type(self)._counter += 1
        self.id = f"device-{config_entry_id}-{type(self)._counter}"
        self.name = name
        self.name_by_user = None
        self.disabled_by = None
        self.via_device_id = via_device_id
        self.via_device = via_device
        self.manufacturer = manufacturer
        self.model = model
        self.sw_version = sw_version
        self.entry_type = entry_type
        self.configuration_url = configuration_url
        self.translation_key = translation_key
        self.translation_placeholders = translation_placeholders
        subentry_set: set[str | None]
        if config_subentry_id is None:
            subentry_set = {None}
        else:
            subentry_set = {config_subentry_id}
        self.config_entries_subentries: dict[str, set[str | None]] = {
            config_entry_id: set(subentry_set)
        }
        # Backwards-compat attribute used by legacy assertions; keep in sync with
        # the single-subentry view when applicable.
        self.config_subentry_id = config_subentry_id

    def _sync_config_subentry_id(self, entry_id: str) -> None:
        """Keep the legacy config_subentry_id attribute aligned with mappings."""

        subentries = self.config_entries_subentries.get(entry_id)
        if not subentries:
            self.config_subentry_id = None
            return
        # Prefer deterministic ordering for stable expectations.
        non_null = [candidate for candidate in subentries if candidate is not None]
        if len(subentries) == 1 and not non_null:
            self.config_subentry_id = None
        elif len(non_null) == 1:
            self.config_subentry_id = non_null[0]
        else:
            # When multiple tracker subentries are attached, surface None to make
            # assertions explicitly inspect the mapping instead of the shortcut.
            self.config_subentry_id = None


_UNSET_DEVICE = object()


class _FakeDeviceRegistry:
    """Fake device registry capturing `async_get_or_create` calls."""

    def __init__(self) -> None:
        self.created: list[dict[str, Any]] = []
        self.updated: list[dict[str, Any]] = []
        self.devices: list[_FakeDeviceEntry] = []

    def async_get(self, device_id: str) -> _FakeDeviceEntry | None:
        for device in self.devices:
            if device.id == device_id:
                return device
        return None

    def async_get_device(
        self, *, identifiers: set[tuple[str, str]]
    ) -> _FakeDeviceEntry | None:
        for device in self.devices:
            if identifiers & device.identifiers:
                return device
        return None

    def async_get_or_create(
        self,
        *,
        config_entry_id: str,
        identifiers: set[tuple[str, str]],
        manufacturer: str,
        model: str,
        name: str | None = None,
        via_device_id: str | None = None,
        via_device: tuple[str, str] | None = None,
        **kwargs: Any,
    ) -> _FakeDeviceEntry:
        existing = self.async_get_device(identifiers=identifiers)
        if existing is not None:
            mapping = {
                entry_id: set(subentries)
                for entry_id, subentries in existing.config_entries_subentries.items()
            }
            config_entries = set(existing.config_entries)
            config_entries.add(config_entry_id)
            subentries = mapping.setdefault(config_entry_id, set())
            provided_subentry = kwargs.get("config_subentry_id")
            if provided_subentry is not None:
                subentries.add(provided_subentry)
            elif not subentries:
                subentries.add(None)
            new_entry = replace(
                existing,
                name=name if name is not None else existing.name,
                manufacturer=manufacturer,
                model=model,
                sw_version=kwargs.get("sw_version"),
                entry_type=kwargs.get("entry_type"),
                configuration_url=kwargs.get("configuration_url"),
                translation_key=kwargs.get("translation_key"),
                translation_placeholders=cast(
                    Mapping[str, str] | None,
                    kwargs.get("translation_placeholders"),
                ),
                config_entries=frozenset(config_entries),
                config_entries_subentries=self._normalize_subentries(mapping),
                config_subentry_id=self._canonical_config_subentry(mapping),
            )
            self._store(new_entry)
            return new_entry

        entry = _FakeDeviceEntry(
            identifiers=identifiers,
            config_entry_id=config_entry_id,
            name=name,
            via_device_id=via_device_id,
            via_device=via_device,
            manufacturer=manufacturer,
            model=model,
            sw_version=kwargs.get("sw_version"),
            entry_type=kwargs.get("entry_type"),
            configuration_url=kwargs.get("configuration_url"),
            translation_key=kwargs.get("translation_key"),
            translation_placeholders=kwargs.get("translation_placeholders"),
            config_subentry_id=kwargs.get("config_subentry_id"),
        )
        self.devices.append(entry)
        self.created.append(
            {
                "config_entry_id": config_entry_id,
                "identifiers": identifiers,
                "manufacturer": manufacturer,
                "model": model,
                "name": name,
                "via_device_id": via_device_id,
                "via_device": via_device,
                "sw_version": kwargs.get("sw_version"),
                "entry_type": kwargs.get("entry_type"),
                "configuration_url": kwargs.get("configuration_url"),
                "translation_key": kwargs.get("translation_key"),
                "translation_placeholders": kwargs.get("translation_placeholders"),
                "config_subentry_id": kwargs.get("config_subentry_id"),
            }
        )
        return entry

    def async_update_device(
        self,
        *,
        device_id: str,
        new_identifiers: Iterable[tuple[str, str]] | None = None,
        via_device_id: Any = _UNSET_DEVICE,
        name: str | None = None,
        config_subentry_id: str | None | object = _UNSET_DEVICE,
        translation_key: str | None = None,
        translation_placeholders: dict[str, str] | None = None,
        add_config_entry_id: str | None = None,
        add_config_subentry_id: str | None = None,
        remove_config_entry_id: str | None = None,
        remove_config_subentry_id: str | None = None,
        **kwargs: Any,
    ) -> None:
        for device in self.devices:
            if device.id == device_id:
                direct_config_subentry = config_subentry_id
                if new_identifiers is not None:
                    device.identifiers = set(new_identifiers)
                if via_device_id is not _UNSET_DEVICE:
                    device.via_device_id = cast(str | None, via_device_id)
                if name is not None:
                    device.name = name
                if translation_key is not None:
                    device.translation_key = translation_key
                if translation_placeholders is not None:
                    device.translation_placeholders = translation_placeholders
                if (
                    direct_config_subentry is not _UNSET_DEVICE
                    and add_config_entry_id is None
                ):
                    raise AssertionError(
                        "config_subentry_id provided without add_config_entry_id"
                    )
                if add_config_entry_id:
                    device.config_entries.add(add_config_entry_id)
                    subentries = device.config_entries_subentries.setdefault(
                        add_config_entry_id, set()
                    )
                    if add_config_subentry_id is None:
                        subentries.add(None)
                    else:
                        subentries.add(add_config_subentry_id)
                    device._sync_config_subentry_id(add_config_entry_id)
                elif add_config_subentry_id is not None:
                    # Tests cover the "missing add_config_entry_id" regression by
                    # recording the raw payload. Mimic Home Assistant's error by
                    # raising so assertions fail loudly instead of silently mutating
                    # the stub state.
                    raise AssertionError(
                        "add_config_subentry_id provided without add_config_entry_id"
                    )
                if remove_config_entry_id:
                    subentries = device.config_entries_subentries.get(
                        remove_config_entry_id
                    )
                    if remove_config_subentry_id is None:
                        if subentries is not None:
                            subentries.discard(None)
                            if not subentries:
                                device.config_entries_subentries.pop(
                                    remove_config_entry_id, None
                                )
                                device.config_entries.discard(remove_config_entry_id)
                    elif subentries is not None:
                        subentries.discard(remove_config_subentry_id)
                        if not subentries:
                            device.config_entries_subentries.pop(
                                remove_config_entry_id, None
                            )
                            device.config_entries.discard(remove_config_entry_id)
                    device._sync_config_subentry_id(remove_config_entry_id)
                if "manufacturer" in kwargs:
                    device.manufacturer = kwargs["manufacturer"]
                if "model" in kwargs:
                    device.model = kwargs["model"]
                if "sw_version" in kwargs:
                    device.sw_version = kwargs["sw_version"]
                if "entry_type" in kwargs:
                    device.entry_type = kwargs["entry_type"]
                if "configuration_url" in kwargs:
                    device.configuration_url = kwargs["configuration_url"]

                if direct_config_subentry is not _UNSET_DEVICE:
                    direct_value = cast(str | None, direct_config_subentry)
                    target_entries: list[str] = []
                    if add_config_entry_id:
                        target_entries.append(add_config_entry_id)
                    target_entries.extend(
                        entry_id
                        for entry_id in device.config_entries_subentries
                        if isinstance(entry_id, str)
                    )
                    if not target_entries:
                        target_entries.extend(
                            entry_id
                            for entry_id in device.config_entries
                            if isinstance(entry_id, str)
                        )
                    seen_entries: set[str] = set()
                    for entry_id in target_entries:
                        if not entry_id or entry_id in seen_entries:
                            continue
                        seen_entries.add(entry_id)
                        subentries = device.config_entries_subentries.setdefault(
                            entry_id, set()
                        )
                        subentries.clear()
                        subentries.add(direct_value)
                        device._sync_config_subentry_id(entry_id)

                recorded_subentry = (
                    cast(str | None, direct_config_subentry)
                    if direct_config_subentry is not _UNSET_DEVICE
                    else add_config_subentry_id
                )
                self.updated.append(
                    {
                        "device_id": device_id,
                        "new_identifiers": None
                        if new_identifiers is None
                        else set(new_identifiers),
                        "via_device_id": None
                        if via_device_id is _UNSET_DEVICE
                        else cast(str | None, via_device_id),
                        "name": name,
                        "translation_key": translation_key,
                        "translation_placeholders": translation_placeholders,
                        "config_entry_id": add_config_entry_id,
                        "config_subentry_id": recorded_subentry,
                        "add_config_entry_id": add_config_entry_id,
                        "add_config_subentry_id": (
                            None
                            if direct_config_subentry is not _UNSET_DEVICE
                            else add_config_subentry_id
                        ),
                        "remove_config_entry_id": remove_config_entry_id,
                        "remove_config_subentry_id": remove_config_subentry_id,
                        "manufacturer": kwargs.get("manufacturer"),
                        "model": kwargs.get("model"),
                        "sw_version": kwargs.get("sw_version"),
                        "entry_type": kwargs.get("entry_type"),
                        "configuration_url": kwargs.get("configuration_url"),
                    }
                )
                return
        raise AssertionError(f"Unknown device_id {device_id}")


_UNSET = object()


@dataclass(frozen=True)
class _FrozenDeviceEntry:
    """Frozen stand-in mirroring Home Assistant's DeviceEntry dataclass."""

    id: str
    identifiers: frozenset[tuple[str, str]]
    config_entries: frozenset[str]
    name: str | None = None
    name_by_user: str | None = None
    disabled_by: Any | None = None
    via_device_id: str | None = None
    via_device: tuple[str, str] | None = None
    manufacturer: str | None = None
    model: str | None = None
    sw_version: str | None = None
    entry_type: Any | None = None
    configuration_url: str | None = None
    translation_key: str | None = None
    translation_placeholders: Mapping[str, str] | None = None
    config_subentry_id: str | None = None
    config_entries_subentries: Mapping[str, frozenset[str | None]] = MappingProxyType(
        {}
    )


class _FrozenDeviceRegistry:
    """Device registry stub that returns frozen entries and clones on update."""

    def __init__(self) -> None:
        self.created: list[dict[str, Any]] = []
        self.updated: list[dict[str, Any]] = []
        self.devices: list[_FrozenDeviceEntry] = []
        self._devices: dict[str, _FrozenDeviceEntry] = {}
        self._counter = 0

    def _next_id(self, entry_id: str) -> str:
        self._counter += 1
        return f"frozen-{entry_id}-{self._counter}"

    def _store(self, entry: _FrozenDeviceEntry) -> None:
        self._devices[entry.id] = entry
        for idx, existing in enumerate(self.devices):
            if existing.id == entry.id:
                self.devices[idx] = entry
                break
        else:
            self.devices.append(entry)

    @staticmethod
    def _normalize_subentries(
        mapping: Mapping[str, set[str | None]],
    ) -> Mapping[str, frozenset[str | None]]:
        normalized: dict[str, frozenset[str | None]] = {}
        for entry_id, items in mapping.items():
            if not items:
                continue
            subset = {item for item in items if item is not None}
            if None in items:
                subset.add(None)
            normalized[entry_id] = frozenset(subset)
        return MappingProxyType(normalized)

    @staticmethod
    def _canonical_config_subentry(
        mapping: Mapping[str, set[str | None]],
    ) -> str | None:
        non_null = [
            candidate
            for subentries in mapping.values()
            for candidate in subentries
            if candidate is not None
        ]
        if len(non_null) == 1:
            return non_null[0]
        return None

    def async_get(self, device_id: str) -> _FrozenDeviceEntry | None:
        return self._devices.get(device_id)

    def async_get_device(
        self, *, identifiers: set[tuple[str, str]]
    ) -> _FrozenDeviceEntry | None:
        for entry in self._devices.values():
            if identifiers & set(entry.identifiers):
                return entry
        return None

    def async_get_or_create(
        self,
        *,
        config_entry_id: str,
        identifiers: set[tuple[str, str]],
        manufacturer: str,
        model: str,
        name: str | None = None,
        via_device_id: str | None = None,
        via_device: tuple[str, str] | None = None,
        **kwargs: Any,
    ) -> _FrozenDeviceEntry:
        existing = self.async_get_device(identifiers=identifiers)
        if existing is not None:
            return existing

        device_id = self._next_id(config_entry_id)
        initial_subentries: dict[str, set[str | None]] = {}
        provided_subentry = kwargs.get("config_subentry_id")
        initial_subentries[config_entry_id] = (
            {provided_subentry} if provided_subentry is not None else {None}
        )
        entry = _FrozenDeviceEntry(
            id=device_id,
            identifiers=frozenset(identifiers),
            config_entries=frozenset({config_entry_id}),
            name=name,
            via_device_id=via_device_id,
            via_device=via_device,
            manufacturer=manufacturer,
            model=model,
            sw_version=kwargs.get("sw_version"),
            entry_type=kwargs.get("entry_type"),
            configuration_url=kwargs.get("configuration_url"),
            translation_key=kwargs.get("translation_key"),
            translation_placeholders=cast(
                Mapping[str, str] | None, kwargs.get("translation_placeholders")
            ),
            config_subentry_id=self._canonical_config_subentry(initial_subentries),
            config_entries_subentries=self._normalize_subentries(initial_subentries),
        )
        self._store(entry)
        self.created.append(
            {
                "config_entry_id": config_entry_id,
                "identifiers": set(identifiers),
                "manufacturer": manufacturer,
                "model": model,
                "name": name,
                "via_device_id": via_device_id,
                "via_device": via_device,
                "sw_version": kwargs.get("sw_version"),
                "entry_type": kwargs.get("entry_type"),
                "configuration_url": kwargs.get("configuration_url"),
                "translation_key": kwargs.get("translation_key"),
                "translation_placeholders": kwargs.get("translation_placeholders"),
                "config_subentry_id": kwargs.get("config_subentry_id"),
            }
        )
        return entry

    def async_update_device(
        self,
        *,
        device_id: str,
        new_identifiers: Iterable[tuple[str, str]] | None = None,
        via_device_id: str | None = None,
        name: str | None | object = _UNSET,
        config_subentry_id: str | None | object = _UNSET,
        translation_key: str | None = None,
        translation_placeholders: Mapping[str, str] | None = None,
        add_config_entry_id: str | None = None,
        add_config_subentry_id: str | None = None,
        remove_config_entry_id: str | None = None,
        remove_config_subentry_id: str | None = None,
        **kwargs: Any,
    ) -> None:
        entry = self._devices.get(device_id)
        if entry is None:
            raise AssertionError(f"Unknown device_id {device_id}")

        mapping = {
            entry_id: set(subentries)
            for entry_id, subentries in entry.config_entries_subentries.items()
        }
        config_entries = set(entry.config_entries)

        replace_kwargs: dict[str, Any] = {}
        if new_identifiers is not None:
            replace_kwargs["identifiers"] = frozenset(new_identifiers)
        if via_device_id is not None:
            replace_kwargs["via_device_id"] = via_device_id
        if name is not _UNSET:
            replace_kwargs["name"] = cast(str | None, name)
        if translation_key is not None:
            replace_kwargs["translation_key"] = translation_key
        if translation_placeholders is not None:
            replace_kwargs["translation_placeholders"] = dict(translation_placeholders)
        for field in (
            "manufacturer",
            "model",
            "sw_version",
            "entry_type",
            "configuration_url",
        ):
            if field in kwargs:
                replace_kwargs[field] = kwargs[field]

        direct_config_subentry = config_subentry_id
        if direct_config_subentry is not _UNSET:
            direct_value = cast(str | None, direct_config_subentry)
            target_entries: list[str] = []
            if add_config_entry_id:
                target_entries.append(add_config_entry_id)
            if not target_entries:
                target_entries.extend(mapping.keys())
            if not target_entries:
                target_entries.extend(
                    candidate
                    for candidate in entry.config_entries
                    if isinstance(candidate, str)
                )
            seen_entries: set[str] = set()
            for entry_id in target_entries:
                if (
                    not isinstance(entry_id, str)
                    or not entry_id
                    or entry_id in seen_entries
                ):
                    continue
                seen_entries.add(entry_id)
                bucket = mapping.setdefault(entry_id, set())
                bucket.clear()
                bucket.add(direct_value)

        if add_config_entry_id:
            config_entries.add(add_config_entry_id)
            subentries = mapping.setdefault(add_config_entry_id, set())
            if add_config_subentry_id is None:
                subentries.add(None)
            else:
                subentries.add(add_config_subentry_id)
        elif add_config_subentry_id is not None:
            raise AssertionError(
                "add_config_subentry_id provided without add_config_entry_id"
            )

        if remove_config_entry_id:
            subentries = mapping.get(remove_config_entry_id)
            if remove_config_subentry_id is None:
                if subentries is not None:
                    subentries.discard(None)
                    if not subentries:
                        mapping.pop(remove_config_entry_id, None)
                        config_entries.discard(remove_config_entry_id)
            elif subentries is not None:
                subentries.discard(remove_config_subentry_id)
                if not subentries:
                    mapping.pop(remove_config_entry_id, None)
                    config_entries.discard(remove_config_entry_id)

        replace_kwargs["config_entries"] = frozenset(config_entries)
        replace_kwargs["config_entries_subentries"] = self._normalize_subentries(
            mapping
        )
        replace_kwargs["config_subentry_id"] = self._canonical_config_subentry(mapping)

        recorded_subentry = (
            cast(str | None, direct_config_subentry)
            if direct_config_subentry is not _UNSET
            else add_config_subentry_id
        )
        new_entry = replace(entry, **replace_kwargs)
        self._store(new_entry)
        self.updated.append(
            {
                "device_id": device_id,
                "new_identifiers": None
                if new_identifiers is None
                else set(new_identifiers),
                "via_device_id": via_device_id,
                "name": None if name is _UNSET else cast(str | None, name),
                "translation_key": translation_key,
                "translation_placeholders": translation_placeholders,
                "config_entry_id": add_config_entry_id,
                "config_subentry_id": recorded_subentry,
                "add_config_entry_id": add_config_entry_id,
                "add_config_subentry_id": (
                    None
                    if direct_config_subentry is not _UNSET
                    else add_config_subentry_id
                ),
                "remove_config_entry_id": remove_config_entry_id,
                "remove_config_subentry_id": remove_config_subentry_id,
                "manufacturer": kwargs.get("manufacturer"),
                "model": kwargs.get("model"),
                "sw_version": kwargs.get("sw_version"),
                "entry_type": kwargs.get("entry_type"),
                "configuration_url": kwargs.get("configuration_url"),
            }
        )

    def seed_device(
        self,
        *,
        identifiers: Iterable[tuple[str, str]],
        config_entry_id: str,
        name: str | None = None,
        via_device_id: str | None = None,
        config_subentry_id: str | None = None,
    ) -> _FrozenDeviceEntry:
        device_id = self._next_id(config_entry_id)
        initial_subentries: dict[str, set[str | None]] = {
            config_entry_id: {config_subentry_id} if config_subentry_id else {None}
        }
        entry = _FrozenDeviceEntry(
            id=device_id,
            identifiers=frozenset(identifiers),
            config_entries=frozenset({config_entry_id}),
            name=name,
            via_device_id=via_device_id,
            config_subentry_id=self._canonical_config_subentry(initial_subentries),
            config_entries_subentries=self._normalize_subentries(initial_subentries),
        )
        self._store(entry)
        return entry


class _TranslationRejectingRegistry(_FakeDeviceRegistry):
    """Device registry that rejects translation metadata for service devices."""

    def __init__(self) -> None:
        super().__init__()
        self.create_attempts: list[dict[str, bool]] = []
        self.update_attempts: list[dict[str, bool]] = []

    def async_get_or_create(
        self,
        *,
        config_entry_id: str,
        identifiers: set[tuple[str, str]],
        manufacturer: str,
        model: str,
        name: str | None = None,
        via_device_id: str | None = None,
        via_device: tuple[str, str] | None = None,
        **kwargs: Any,
    ) -> _FakeDeviceEntry:
        has_translation_key = "translation_key" in kwargs
        has_translation_placeholders = "translation_placeholders" in kwargs
        self.create_attempts.append(
            {
                "has_translation_key": has_translation_key,
                "has_translation_placeholders": has_translation_placeholders,
            }
        )
        if has_translation_key or has_translation_placeholders:
            raise TypeError("unexpected keyword argument 'translation_key'")
        return super().async_get_or_create(
            config_entry_id=config_entry_id,
            identifiers=identifiers,
            manufacturer=manufacturer,
            model=model,
            name=name,
            via_device_id=via_device_id,
            via_device=via_device,
            **kwargs,
        )

    def async_update_device(self, *, device_id: str, **kwargs: Any) -> None:
        has_translation_key = "translation_key" in kwargs
        has_translation_placeholders = "translation_placeholders" in kwargs
        self.update_attempts.append(
            {
                "has_translation_key": has_translation_key,
                "has_translation_placeholders": has_translation_placeholders,
            }
        )
        if has_translation_key or has_translation_placeholders:
            raise TypeError("unexpected keyword argument 'translation_key'")
        return super().async_update_device(device_id=device_id, **kwargs)

    def async_get(self, device_id: str) -> _FakeDeviceEntry | None:
        for device in self.devices:
            if device.id == device_id:
                return device
        return None


@pytest.fixture
def fake_registry(monkeypatch: pytest.MonkeyPatch) -> _FakeDeviceRegistry:
    """Patch Home Assistant's device registry helper with a lightweight stub."""

    _FakeDeviceEntry._counter = 0
    if not hasattr(dr, "DeviceEntryType"):
        monkeypatch.setattr(
            dr,
            "DeviceEntryType",
            SimpleNamespace(SERVICE="service"),
            raising=False,
        )
    registry = _FakeDeviceRegistry()
    monkeypatch.setattr(dr, "async_get", lambda _hass: registry)
    return registry


@pytest.fixture
def frozen_registry(monkeypatch: pytest.MonkeyPatch) -> _FrozenDeviceRegistry:
    """Patch the device registry helper with a frozen-entry stub."""

    if not hasattr(dr, "DeviceEntryType"):
        monkeypatch.setattr(
            dr,
            "DeviceEntryType",
            SimpleNamespace(SERVICE="service"),
            raising=False,
        )
    registry = _FrozenDeviceRegistry()
    monkeypatch.setattr(dr, "async_get", lambda _hass: registry)
    return registry


@pytest.fixture
def stub_registry(monkeypatch: pytest.MonkeyPatch):
    """Expose the shared stub registry with mapping access for hub tests."""

    registry = dr.async_get(None)
    monkeypatch.setattr(dr, "async_get", lambda _hass: registry)
    return registry


def _build_entry_with_subentries(entry_id: str) -> SimpleNamespace:
    service_subentry = ConfigSubentry(
        data=MappingProxyType({"group_key": SERVICE_SUBENTRY_KEY}),
        subentry_type=SUBENTRY_TYPE_SERVICE,
        title="Service",
        unique_id=f"{entry_id}-service",
        subentry_id=_stable_subentry_id(entry_id, SERVICE_SUBENTRY_KEY),
    )
    tracker_subentry = ConfigSubentry(
        data=MappingProxyType(
            {"group_key": TRACKER_SUBENTRY_KEY, "visible_device_ids": []}
        ),
        subentry_type=SUBENTRY_TYPE_TRACKER,
        title="Trackers",
        unique_id=f"{entry_id}-tracker",
        subentry_id=_stable_subentry_id(entry_id, TRACKER_SUBENTRY_KEY),
    )
    return SimpleNamespace(
        entry_id=entry_id,
        title="Google Find My",
        data={},
        options={},
        subentries={
            service_subentry.subentry_id: service_subentry,
            tracker_subentry.subentry_id: tracker_subentry,
        },
        runtime_data=None,
        service_subentry_id=service_subentry.subentry_id,
        tracker_subentry_id=tracker_subentry.subentry_id,
    )


def _prepare_coordinator_for_registry(
    coordinator: GoogleFindMyCoordinator, entry: SimpleNamespace
) -> None:
    loop_stub = SimpleNamespace(call_soon_threadsafe=lambda *args, **kwargs: None)
    hass_stub = SimpleNamespace(loop=loop_stub, data={DOMAIN: {}})
    coordinator.hass = hass_stub  # type: ignore[assignment]
    coordinator.config_entry = entry  # type: ignore[attr-defined]
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    coordinator.data = []
    coordinator._enabled_poll_device_ids = set()
    coordinator.allow_history_fallback = False
    coordinator.device_poll_delay = 5
    coordinator.min_poll_interval = 60
    coordinator.location_poll_interval = 120
    coordinator._subentry_metadata = {}
    coordinator._subentry_snapshots = {}
    coordinator._feature_to_subentry = {}
    coordinator._default_subentry_key_value = TRACKER_SUBENTRY_KEY
    coordinator._subentry_manager = None
    coordinator._warned_bad_identifier_devices = set()
    coordinator._diag = SimpleNamespace(
        add_warning=lambda **kwargs: None,
        remove_warning=lambda *args, **kwargs: None,
    )


def test_fake_registry_requires_parent_entry_for_subentry(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Stub registry mirrors HA guard against orphaned subentries."""

    entry_id = "entry-guard"
    device = fake_registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry_id,
        identifiers={(DOMAIN, "entry-guard:device-1")},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Existing Device",
        config_subentry_id=None,
    )

    with pytest.raises(
        AssertionError, match="config_subentry_id provided without add_config_entry_id"
    ):
        fake_registry.async_update_device(  # type: ignore[attr-defined]
            device_id=device.id, config_subentry_id="tracker-subentry"
        )


def test_modern_registry_typeerror_does_not_trigger_legacy_retry() -> None:
    """Modern registries propagate TypeError instead of legacy rewrites."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)

    # Reminder: Home Assistant Core (2025.11) already injects
    # `add_config_subentry_id` when the registry supports it. The
    # coordinator must surface those TypeErrors directly instead of
    # rewriting them to legacy `config_subentry_id` fallbacks here.

    def modern_update_device(
        *, device_id: str, add_config_subentry_id: str | None = None
    ) -> None:
        raise TypeError("add_config_subentry_id not permitted in this test")

    with pytest.raises(TypeError):
        coordinator._call_device_registry_api(
            modern_update_device,
            base_kwargs={"device_id": "device-1", "config_subentry_id": "sub-1"},
        )


def test_devices_register_without_service_parent(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Newly created tracker devices must remain standalone without service parents."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-1"

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices
    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    assert fake_registry.created[0]["identifiers"] == {(DOMAIN, "entry-42:abc123")}
    assert fake_registry.created[0]["via_device"] is None
    assert fake_registry.created[0]["via_device_id"] is None
    assert not fake_registry.updated


def test_hub_entry_skips_registry_updates(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Hub config entries must not claim tracker devices in the registry."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-hub")
    entry.data = {"subentry_type": SUBENTRY_TYPE_HUB}
    entry.subentries = {}
    _prepare_coordinator_for_registry(coordinator, entry)

    devices = [{"id": "ghost", "name": "Ghost"}]
    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created == 0
    assert fake_registry.created == []
    assert fake_registry.updated == []


def test_tracker_subentry_falls_back_to_metadata_when_entry_empty(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Tracker devices still claim the tracker subentry without stored subentries."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = SimpleNamespace(
        entry_id="entry-empty",
        title="Google Find My",
        data={},
        options={},
        subentries={},
        runtime_data=None,
        service_subentry_id=None,
        tracker_subentry_id=None,
    )
    _prepare_coordinator_for_registry(coordinator, entry)

    devices = [{"id": "ghost", "name": "Ghost"}]
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    tracker_meta = coordinator.get_subentry_metadata(key=TRACKER_SUBENTRY_KEY)

    assert tracker_meta is not None
    assert tracker_meta.config_subentry_id is not None
    assert created == 1
    assert (
        fake_registry.created[0]["config_subentry_id"]
        == tracker_meta.config_subentry_id
    )


def test_service_device_records_fallback_subentry_id(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Service device uses stable metadata when explicit subentry ids are missing."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = SimpleNamespace(
        entry_id="entry-empty",
        title="Google Find My",
        data={},
        options={},
        subentries={},
        runtime_data=None,
        service_subentry_id=None,
        tracker_subentry_id=None,
    )
    _prepare_coordinator_for_registry(coordinator, entry)

    coordinator._ensure_service_device_exists()

    service_meta = coordinator.get_subentry_metadata(key=SERVICE_SUBENTRY_KEY)

    assert service_meta is not None
    assert service_meta.config_subentry_id is not None
    assert (
        fake_registry.created[0]["config_subentry_id"]
        == service_meta.config_subentry_id
    )


def test_legacy_device_migrates_without_service_parent(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Legacy tracker devices keep their standalone status during migration."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-1"

    legacy = _FakeDeviceEntry(
        identifiers={(DOMAIN, "abc123")},
        config_entry_id="entry-42",
        name=None,
        via_device_id=None,
    )
    fake_registry.devices.append(legacy)

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices
    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    assert legacy.via_device_id is None
    assert legacy.identifiers == {(DOMAIN, "abc123"), (DOMAIN, "entry-42:abc123")}
    assert fake_registry.updated[0]["via_device_id"] is None
    assert fake_registry.updated[0]["config_subentry_id"] == entry.tracker_subentry_id
    assert fake_registry.updated[0]["add_config_subentry_id"] in (
        None,
        entry.tracker_subentry_id,
    )
    assert fake_registry.updated[0]["add_config_entry_id"] == entry.entry_id
    assert fake_registry.updated[-1]["remove_config_entry_id"] in (entry.entry_id, None)
    assert fake_registry.updated[-1]["remove_config_subentry_id"] in (
        entry.tracker_subentry_id,
        None,
    )
    assert legacy.name == "Pixel"
    assert legacy.config_subentry_id == entry.tracker_subentry_id


def test_frozen_registry_updates_do_not_raise(
    frozen_registry: _FrozenDeviceRegistry,
) -> None:
    """Registry sync handles frozen DeviceEntry objects without direct mutation."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._ensure_service_device_exists()

    legacy = frozen_registry.seed_device(
        identifiers={(DOMAIN, "abc123")},
        config_entry_id="entry-42",
    )

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    assert frozen_registry.updated
    assert frozen_registry.async_get(legacy.id) is not None


def test_frozen_legacy_device_merges_identifiers(
    frozen_registry: _FrozenDeviceRegistry,
) -> None:
    """Legacy identifiers merge into a single frozen DeviceEntry with full metadata."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._ensure_service_device_exists()

    legacy = frozen_registry.seed_device(
        identifiers={(DOMAIN, "abc123")},
        config_entry_id="entry-42",
    )

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices

    coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    refreshed = frozen_registry.async_get(legacy.id)
    assert refreshed is not None
    assert refreshed.identifiers == frozenset(
        {(DOMAIN, "abc123"), (DOMAIN, "entry-42:abc123")}
    )
    assert refreshed.via_device_id is None
    assert refreshed.config_subentry_id == entry.tracker_subentry_id


def test_frozen_registry_removes_hub_link_with_frozenset(
    frozen_registry: _FrozenDeviceRegistry,
) -> None:
    """Hub links are removed when subentry sets are exposed as frozensets."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._ensure_service_device_exists()

    existing = frozen_registry.seed_device(
        identifiers={(DOMAIN, "entry-42:abc123")},
        config_entry_id=entry.entry_id,
        name="Pixel",
        config_subentry_id=entry.tracker_subentry_id,
    )

    frozen_registry.async_update_device(
        device_id=existing.id,
        add_config_entry_id=entry.entry_id,
        add_config_subentry_id=None,
    )
    frozen_registry.updated.clear()

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    assert frozen_registry.updated
    # End state, not keyword shape (see the note in
    # ``test_service_device_heals_config_subentry``). The point of this test is
    # the frozenset exposure, and that shows in the resulting link set below.
    refreshed = frozen_registry.async_get(existing.id)
    assert refreshed is not None
    subentries = refreshed.config_entries_subentries.get(entry.entry_id)
    assert subentries is not None
    assert None not in subentries
    assert entry.tracker_subentry_id in subentries


def test_existing_device_remains_standalone(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Existing namespaced devices keep operating without a service-device parent."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-1"

    existing = _FakeDeviceEntry(
        identifiers={(DOMAIN, "entry-42:abc123")},
        config_entry_id="entry-42",
        name="Pixel",
        via_device_id=None,
    )
    fake_registry.devices.append(existing)

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices
    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    assert fake_registry.updated, "Expected the existing device to be updated"
    # The recorded write has to belong to the device under test, otherwise a
    # cross-device mutation passes unnoticed (``tests/AGENTS.md``, registry stub
    # checklist, point 3). Only the *payload shape* is dropped here, not the
    # association and not the end state.
    assert fake_registry.updated[0]["device_id"] == existing.id
    # End state, not keyword shape (see the note in
    # ``test_service_device_heals_config_subentry``).
    assert existing.via_device_id is None
    assert existing.config_subentry_id == entry.tracker_subentry_id
    assert existing.config_entries_subentries[entry.entry_id] == {
        entry.tracker_subentry_id
    }


def test_existing_device_backfills_config_subentry(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Existing devices missing config_subentry_id are linked to the tracker subentry."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-1"

    existing = _FakeDeviceEntry(
        identifiers={(DOMAIN, "abc123"), (DOMAIN, "entry-42:abc123")},
        config_entry_id="entry-42",
        name="Pixel",
        via_device_id="svc-device-1",
        config_subentry_id=None,
    )
    fake_registry.devices.append(existing)

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    assert len(fake_registry.updated) >= 1
    assert fake_registry.updated[0]["device_id"] == existing.id
    # End state, not keyword shape (see the note in
    # ``test_service_device_heals_config_subentry``).
    assert existing.config_subentry_id == entry.tracker_subentry_id
    assert existing.config_entries_subentries[entry.entry_id] == {
        entry.tracker_subentry_id
    }
    assert existing.via_device_id is None


def test_existing_device_removes_extraneous_tracker_links(
    fake_registry: _FakeDeviceRegistry, caplog: pytest.LogCaptureFixture
) -> None:
    """Extraneous tracker links for the current entry are removed during healing."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-extraneous")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-1"

    existing = _FakeDeviceEntry(
        identifiers={(DOMAIN, f"{entry.entry_id}:abc123")},
        config_entry_id=entry.entry_id,
        name="Pixel",
        via_device_id=None,
        config_subentry_id=entry.tracker_subentry_id,
    )
    existing.config_entries_subentries[entry.entry_id].add("orphan-subentry")
    existing._sync_config_subentry_id(entry.entry_id)
    fake_registry.devices.append(existing)

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices

    caplog.set_level("DEBUG")
    coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    removal_payload = next(
        payload
        for payload in fake_registry.updated
        if payload.get("remove_config_subentry_id") == "orphan-subentry"
    )
    assert removal_payload["remove_config_entry_id"] == entry.entry_id

    refreshed_links = existing.config_entries_subentries.get(entry.entry_id)
    assert refreshed_links == {entry.tracker_subentry_id}
    assert any(
        "Removed extraneous config_subentry_id links" in record.message
        for record in caplog.records
    )


def test_existing_device_name_refresh_does_not_readd_hub_link(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Name refreshes avoid touching config-entry linkage for tracker devices."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-1"

    existing = _FakeDeviceEntry(
        identifiers={(DOMAIN, "entry-42:abc123")},
        config_entry_id="entry-42",
        name="Old Label",
        via_device_id="svc-device-1",
        config_subentry_id=entry.tracker_subentry_id,
    )
    fake_registry.devices.append(existing)

    devices = [{"id": "abc123", "name": "Fresh Label"}]
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    assert fake_registry.updated
    payload = fake_registry.updated[-1]
    assert payload["name"] == "Fresh Label"
    assert payload["config_subentry_id"] == entry.tracker_subentry_id
    assert payload["via_device_id"] is None
    assert payload["add_config_entry_id"] in (None, entry.entry_id)
    assert payload["remove_config_entry_id"] is None
    assert existing.via_device_id is None
    assert existing.config_subentry_id == entry.tracker_subentry_id


def test_device_registry_info_is_updated(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Tracker devices update manufacturer/model from decoded metadata."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-meta")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-1"

    existing = _FakeDeviceEntry(
        identifiers={(DOMAIN, f"{entry.entry_id}:tracker-1")},
        config_entry_id=entry.entry_id,
        name="Tracker One",
        manufacturer="Google",
        model="Find My Device",
        config_subentry_id=entry.tracker_subentry_id,
    )
    fake_registry.devices.append(existing)

    devices = [
        {
            "id": "tracker-1",
            "name": "Tracker One",
            "manufacturer": "Acme Corp",
            "model": "Road Runner 1",
        }
    ]
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created == 1
    assert fake_registry.updated
    payload = fake_registry.updated[-1]
    assert payload["manufacturer"] == "Acme Corp"
    assert payload["model"] == "Road Runner 1"

    refreshed = fake_registry.async_get(existing.id)
    assert refreshed is not None
    assert refreshed.manufacturer == "Acme Corp"
    assert refreshed.model == "Road Runner 1"


def test_stub_registry_tracks_mapping_view(stub_registry: Any) -> None:
    """Shared stub keeps mapping and legacy subentry views in sync."""

    registry = stub_registry
    entry_id = "entry-stub-sync"
    device = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry_id,
        identifiers={(DOMAIN, f"{entry_id}:device-1")},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Anchor",
        config_subentry_id="tracker-subentry",
    )

    assert device.config_entries_subentries == {entry_id: {"tracker-subentry"}}
    assert device.config_subentry_id == "tracker-subentry"

    registry.async_update_device(  # type: ignore[attr-defined]
        device_id=device.id,
        add_config_entry_id="other-entry",
        add_config_subentry_id=None,
    )

    assert device.config_entries_subentries["other-entry"] == {None}

    registry.async_update_device(  # type: ignore[attr-defined]
        device_id=device.id,
        remove_config_entry_id=entry_id,
        remove_config_subentry_id=None,
    )

    assert entry_id not in device.config_entries_subentries
    assert device.config_subentry_id is None


def test_hub_name_collision_reuses_existing_tracker(
    stub_registry: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Tracker creation reuses an existing hub-linked device on name collisions."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-hub-reuse")
    registry = stub_registry
    _prepare_coordinator_for_registry(coordinator, entry)

    hub = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={service_device_identifier(entry.entry_id)},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Hub Anchor",
        config_subentry_id=entry.service_subentry_id,
    )

    existing_tracker = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={(DOMAIN, f"{entry.entry_id}:existing")},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Pixel",
        via_device_id=hub.id,
        config_subentry_id=entry.tracker_subentry_id,
    )
    baseline_created = len(registry.created)

    devices = [{"id": "new-device", "name": "Pixel"}]
    coordinator.data = devices

    caplog.set_level("DEBUG")
    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created >= 1
    assert len(registry.created) == baseline_created
    assert any("Reusing hub device" in record.message for record in caplog.records)
    assert existing_tracker.via_device_id == hub.id
    assert existing_tracker.config_subentry_id == entry.tracker_subentry_id


def test_hub_name_collision_reuse_adds_namespaced_identifier(
    stub_registry: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Reused hub devices gain the requesting tracker's namespaced identifier."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-hub-ident")
    registry = stub_registry
    _prepare_coordinator_for_registry(coordinator, entry)

    hub = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={service_device_identifier(entry.entry_id)},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Hub Anchor",
        config_subentry_id=entry.service_subentry_id,
    )

    existing_tracker = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={(DOMAIN, f"{entry.entry_id}:existing")},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Pixel",
        via_device_id=hub.id,
        config_subentry_id=entry.tracker_subentry_id,
    )
    baseline_created = len(registry.created)
    baseline_updates = len(registry.updated)

    devices = [{"id": "new-device", "name": "Pixel"}]
    coordinator.data = devices

    caplog.set_level("DEBUG")
    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created >= 1
    assert len(registry.created) == baseline_created
    assert len(registry.updated) >= baseline_updates + 1
    assert (DOMAIN, f"{entry.entry_id}:new-device") in existing_tracker.identifiers
    assert any(
        update.get("new_identifiers")
        and (DOMAIN, f"{entry.entry_id}:new-device") in update["new_identifiers"]
        for update in registry.updated
    )
    assert existing_tracker.config_subentry_id == entry.tracker_subentry_id
    assert existing_tracker.via_device_id == hub.id


def test_hub_name_collision_reuse_attaches_tracker_link(
    stub_registry: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Reused hub devices gain tracker config links when missing."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-hub-link")
    registry = stub_registry
    _prepare_coordinator_for_registry(coordinator, entry)

    hub = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={service_device_identifier(entry.entry_id)},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Hub Anchor",
        config_subentry_id=entry.service_subentry_id,
    )

    existing_tracker = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={(DOMAIN, f"{entry.entry_id}:existing")},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Pixel",
        via_device_id=hub.id,
        config_subentry_id=None,
    )

    baseline_updates = len(registry.updated)
    devices = [{"id": "new-device", "name": "Pixel"}]
    coordinator.data = devices

    caplog.set_level("DEBUG")
    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created >= 1
    assert len(registry.updated) >= baseline_updates + 1
    assert existing_tracker.config_entries_subentries[entry.entry_id] == {
        entry.tracker_subentry_id
    }
    assert existing_tracker.config_subentry_id == entry.tracker_subentry_id
    assert any(
        update.get("add_config_subentry_id") == entry.tracker_subentry_id
        or update.get("config_subentry_id") == entry.tracker_subentry_id
        for update in registry.updated
    )


def test_hub_name_collision_does_not_reuse_hub_device(
    stub_registry: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Tracker collisions with the hub/device anchor are disambiguated."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-hub-handoff")
    registry = stub_registry
    _prepare_coordinator_for_registry(coordinator, entry)

    hub = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={service_device_identifier(entry.entry_id)},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Pixel",  # Matches the tracker label and should be disambiguated
        config_subentry_id=entry.service_subentry_id,
    )

    baseline_created = len(registry.created)
    devices = [{"id": "hub-collide", "name": "Pixel"}]
    coordinator.data = devices

    caplog.set_level("DEBUG")
    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created == 1
    assert len(registry.created) == baseline_created + 1
    created_payload = registry.created[-1]
    suffix = entry.tracker_subentry_id[-6:]
    assert created_payload["name"] == f"Pixel ({suffix})"
    assert hub.config_subentry_id == entry.service_subentry_id
    assert hub.config_entries_subentries[entry.entry_id] == {entry.service_subentry_id}
    assert not any("Reusing hub device" in record.message for record in caplog.records)
    assert any(
        "Disambiguated device name" in record.message for record in caplog.records
    )


class _DeprecatedDevicesView:
    """Stand-in for Core 2026.9's ``_DeprecatedDeviceRegistryItemsView``.

    Read at tag ``2026.9.1``: iterating yields the ``DeviceEntry`` values, while
    the mapping surface (``values``, ``get``, subscription) still answers but is
    reported as deprecated. The property that matters here is the one a guard
    gets wrong: the view is **not** a ``Mapping`` subclass, so an
    ``isinstance(..., Mapping)`` test is ``False`` and everything behind it is
    skipped without a word.

    Three deviations from the core shape, all deliberate and none of them a
    claim about core. ``__setitem__`` is a stub necessity: the real registry
    writes through its private container, while ``conftest.py``'s double stores
    into ``devices`` directly. ``__contains__`` here is plain key membership,
    where core does value membership for a ``DeviceEntry`` and only treats a
    ``str`` as the deprecated key lookup. And nothing here *reports* the
    deprecated use, because the double's own registry reaches the mapping
    surface for every ``async_get``.

    That last one bounds what this test proves: it discriminates the
    ``isinstance(..., Mapping)`` guard, not the mapping surface. A regression
    that went back to ``dev_reg.devices.values()`` would still pass here; the
    static ratchet in ``tests/test_guard_device_registry_kwargs.py`` is what
    catches that shape.
    """

    def __init__(self, devices: dict[str, Any]) -> None:
        self._devices = devices

    def __iter__(self) -> Iterator[Any]:
        return iter(self._devices.values())

    def __len__(self) -> int:
        return len(self._devices)

    def __getitem__(self, key: str) -> Any:
        return self._devices[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self._devices[key] = value

    def __contains__(self, obj: object) -> bool:
        return obj in self._devices

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        return getattr(self._devices, name)


def test_hub_name_collision_sees_siblings_when_devices_is_a_view(
    stub_registry: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A hub sibling's name is collected on Core 2026.9 as well (``N-22``).

    The collision check walks the registry to learn which names the hub's own
    children already carry. That walk used to sit behind
    ``isinstance(dev_reg.devices, Mapping)``, which holds on the declared
    minimum ``2025.9.1`` and is ``False`` from ``2026.9`` on, where ``devices``
    is a view. The result was not an error but a silent loss of function: the
    sibling was never seen, so the poll created a *second* registry device
    carrying the same label instead of reusing the one already there.

    Which of the two outcomes the walk produces depends on the sibling: one that
    belongs to our entry and is not the hub itself is reused (measured here),
    while a stranger's device only forces a suffix. Reuse is the stronger
    assertion of the two, because "nothing was created" cannot be reached by
    accident.

    The hub carries a *different* name here on purpose. ``hub_device_names`` is
    seeded from the hub itself as well, so a test that let the hub share the
    label would pass through that seeding and never touch the walk at all --
    which is what ``test_hub_name_collision_does_not_reuse_hub_device`` does: it
    creates the hub alone, names it "Pixel" and never gets near the walk. The
    tests that do walk it -- with a "Hub Anchor" hub and a sibling beside it --
    are the three reuse cases above, and every one of them sees the mapping
    shape only.
    """

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-hub-view")
    registry = stub_registry
    _prepare_coordinator_for_registry(coordinator, entry)

    hub = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={service_device_identifier(entry.entry_id)},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Hub Anchor",
        config_subentry_id=entry.service_subentry_id,
    )
    sibling = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={(DOMAIN, f"{entry.entry_id}:sibling")},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Pixel",
        via_device_id=hub.id,
        config_subentry_id=entry.tracker_subentry_id,
    )

    # Swap in the newer core's shape *after* the fixtures are in place: the
    # double stores into ``devices`` by subscription, which the view forwards.
    registry.devices = _DeprecatedDevicesView(registry.devices)

    baseline_created = len(registry.created)
    devices = [{"id": "view-collide", "name": "Pixel"}]
    coordinator.data = devices

    caplog.set_level("DEBUG")
    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created == 1
    assert len(registry.created) == baseline_created, (
        "the walk did not see the hub sibling, so a duplicate device was created"
    )
    assert any(
        f"Reusing hub device 'Pixel' (id={sibling.id})" in record.message
        for record in caplog.records
    )


def test_hub_name_collision_disambiguates_multiple_new_devices(
    stub_registry: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Trackers with duplicate hub labels disambiguate deterministically."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-hub-multi")
    registry = stub_registry
    _prepare_coordinator_for_registry(coordinator, entry)

    registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={service_device_identifier(entry.entry_id)},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Hub Anchor",
        config_subentry_id=entry.service_subentry_id,
    )

    devices = [
        {"id": "tracker-one", "name": "Pixel"},
        {"id": "tracker-two", "name": "Pixel"},
    ]
    coordinator.data = devices

    caplog.set_level("DEBUG")
    baseline_created = len(registry.created)

    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created >= 1
    assert len(registry.created) == baseline_created + 1
    tracker_payload = registry.created[-1]
    assert tracker_payload["name"] == "Pixel"
    assert any("Reusing hub device" in record.message for record in caplog.records)


def test_hub_name_collision_disambiguates_foreign_device(
    stub_registry: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Tracker creation disambiguates names when another hub device owns the label."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-hub-disambiguate")
    registry = stub_registry
    _prepare_coordinator_for_registry(coordinator, entry)

    hub = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={service_device_identifier(entry.entry_id)},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Hub Anchor",
        config_subentry_id=entry.service_subentry_id,
    )

    registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id="other-entry",
        identifiers={(DOMAIN, "foreign-tracker")},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Pixel",
        via_device_id=hub.id,
        config_subentry_id=None,
    )
    baseline_created = len(registry.created)

    devices = [{"id": "new-device", "name": "Pixel"}]
    coordinator.data = devices

    caplog.set_level("DEBUG")
    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created == 1
    assert len(registry.created) == baseline_created + 1
    created_payload = registry.created[-1]
    suffix = entry.tracker_subentry_id[-6:]
    assert created_payload["name"] == f"Pixel ({suffix})"
    assert any(
        "Disambiguated device name" in record.message for record in caplog.records
    )


def test_existing_device_parent_clear_keeps_subentry(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Clearing the tracker parent retains the subentry association."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-1"

    existing = _FakeDeviceEntry(
        identifiers={(DOMAIN, "entry-42:abc123")},
        config_entry_id="entry-42",
        name="Pixel",
        via_device_id="svc-device-1",
        config_subentry_id=entry.tracker_subentry_id,
    )
    fake_registry.devices.append(existing)

    devices = [{"id": "abc123", "name": "Pixel"}]
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    assert fake_registry.updated
    payload = fake_registry.updated[-1]
    assert payload["device_id"] == existing.id
    assert payload["config_subentry_id"] == entry.tracker_subentry_id
    assert payload["via_device_id"] is None
    assert payload["add_config_entry_id"] in (None, entry.entry_id)
    assert payload["remove_config_entry_id"] is None
    assert existing.via_device_id is None
    assert existing.config_subentry_id == entry.tracker_subentry_id


def test_service_device_creation_does_not_modify_tracker_parents(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Tracker devices created before the service device stay standalone after creation."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_ready = False
    coordinator._service_device_id = None

    devices = [
        {"id": "abc123", "name": "Pixel"},
        {"id": "def456", "name": "Tablet"},
    ]

    coordinator.data = devices
    created = coordinator._ensure_registry_for_devices(devices, set())

    assert created == 2
    assert all(entry["via_device"] is None for entry in fake_registry.created)
    assert all(entry["via_device_id"] is None for entry in fake_registry.created)

    # Service-device creation should not mutate tracker device parentage.
    coordinator._ensure_service_device_exists()

    service_ident = service_device_identifier("entry-42")
    service_config_identifier = _service_subentry_identifier(entry)
    service_entry = next(
        entry for entry in fake_registry.devices if service_ident in entry.identifiers
    )
    assert service_entry.translation_key == SERVICE_DEVICE_TRANSLATION_KEY
    assert service_entry.translation_placeholders == {}
    assert service_entry.config_subentry_id == entry.service_subentry_id
    assert service_entry.identifiers == {service_ident, service_config_identifier}

    for device_entry in fake_registry.devices:
        if {service_ident, service_config_identifier} & device_entry.identifiers:
            continue
        assert device_entry.via_device_id is None
        assert device_entry.config_subentry_id == entry.tracker_subentry_id


def test_service_device_translation_rejection_is_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registry helpers rejecting translation kwargs should raise TypeError."""

    _FakeDeviceEntry._counter = 0

    if not hasattr(dr, "DeviceEntryType"):
        monkeypatch.setattr(
            dr,
            "DeviceEntryType",
            SimpleNamespace(SERVICE="service"),
            raising=False,
        )

    registry = _TranslationRejectingRegistry()
    monkeypatch.setattr(dr, "async_get", lambda _hass: registry)

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-translation")
    _prepare_coordinator_for_registry(coordinator, entry)

    with pytest.raises(TypeError):
        coordinator._ensure_service_device_exists()

    assert registry.create_attempts == [
        {"has_translation_key": True, "has_translation_placeholders": True}
    ]
    assert registry.devices == []


def test_service_device_missing_translation_triggers_update(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Service device without translation metadata should be updated."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-no-translation-update")
    _prepare_coordinator_for_registry(coordinator, entry)

    service_ident = service_device_identifier(entry.entry_id)
    service_subentry_ident = _service_subentry_identifier(entry)
    existing_service = _FakeDeviceEntry(
        identifiers={service_ident, service_subentry_ident},
        config_entry_id=entry.entry_id,
        name=None,
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        sw_version=INTEGRATION_VERSION,
        entry_type=dr.DeviceEntryType.SERVICE,
        translation_key=None,
        translation_placeholders=None,
        config_subentry_id=entry.service_subentry_id,
    )
    fake_registry.devices.append(existing_service)

    coordinator._ensure_service_device_exists()

    assert len(fake_registry.updated) == 1
    metadata = fake_registry.updated[0]
    assert metadata["device_id"] == existing_service.id
    assert metadata["translation_key"] == SERVICE_DEVICE_TRANSLATION_KEY
    assert metadata["translation_placeholders"] == {}
    assert metadata["config_subentry_id"] == entry.service_subentry_id


def test_service_device_updates_add_translation(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Existing service devices gain translation metadata when missing."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-42")
    _prepare_coordinator_for_registry(coordinator, entry)

    service_ident = service_device_identifier("entry-42")
    legacy_service = _FakeDeviceEntry(
        identifiers={service_ident},
        config_entry_id="entry-42",
        name=None,
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        sw_version=INTEGRATION_VERSION,
        entry_type=dr.DeviceEntryType.SERVICE,
        translation_key=None,
        translation_placeholders=None,
    )
    fake_registry.devices.append(legacy_service)

    coordinator._ensure_service_device_exists()

    assert legacy_service.translation_key == SERVICE_DEVICE_TRANSLATION_KEY
    assert legacy_service.translation_placeholders == {}
    assert legacy_service.config_subentry_id == entry.service_subentry_id
    service_subentry_ident = _service_subentry_identifier(entry)
    assert legacy_service.identifiers == {service_ident, service_subentry_ident}
    assert fake_registry.updated
    metadata = next(
        payload
        for payload in fake_registry.updated
        if payload.get("translation_key") == SERVICE_DEVICE_TRANSLATION_KEY
    )
    assert metadata["translation_placeholders"] == {}
    assert metadata["config_subentry_id"] == entry.service_subentry_id
    assert metadata["new_identifiers"] == {service_ident, service_subentry_ident}


def test_service_device_missing_subentry(fake_registry: _FakeDeviceRegistry) -> None:
    """Guard against linking the service device to synthesized subentry identifiers."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-missing")
    service_subentry_id = entry.service_subentry_id
    if service_subentry_id is not None:
        entry.subentries.pop(service_subentry_id, None)
    entry.service_subentry_id = None
    _prepare_coordinator_for_registry(coordinator, entry)

    service_ident = service_device_identifier(entry.entry_id)

    coordinator._ensure_service_device_exists()

    service_meta = coordinator.get_subentry_metadata(key=SERVICE_SUBENTRY_KEY)

    assert fake_registry.created, (
        "Service device should be created without subentry metadata"
    )
    assert service_meta is not None
    assert service_meta.config_subentry_id is not None
    create_payload = fake_registry.created[-1]
    service_subentry_ident = (
        DOMAIN,
        f"{entry.entry_id}:{service_meta.config_subentry_id}:service",
    )
    assert create_payload["config_subentry_id"] == service_meta.config_subentry_id
    assert create_payload["identifiers"] == {service_ident, service_subentry_ident}

    service_entry = next(
        device
        for device in fake_registry.devices
        if service_ident in device.identifiers
    )
    assert service_entry.identifiers == {service_ident, service_subentry_ident}
    assert service_entry.config_subentry_id == service_meta.config_subentry_id
    mapping = service_entry.config_entries_subentries.get(entry.entry_id)
    assert mapping == {service_meta.config_subentry_id}

    service_entry.translation_key = None
    service_entry.translation_placeholders = None


def test_service_device_defers_unknown_config_subentry(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Avoid attaching service devices to subentries not yet registered."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = SimpleNamespace(
        entry_id="entry-race",
        title="Google Find My",
        data={},
        options={},
        subentries={},
        runtime_data=None,
        service_subentry_id=None,
        tracker_subentry_id=None,
    )
    _prepare_coordinator_for_registry(coordinator, entry)

    poll_intervals = MappingProxyType(
        {
            "location": coordinator.location_poll_interval,
            "minimum": coordinator.min_poll_interval,
            "device": coordinator.device_poll_delay,
        }
    )
    coordinator._subentry_metadata = {
        SERVICE_SUBENTRY_KEY: SubentryMetadata(
            key=SERVICE_SUBENTRY_KEY,
            config_subentry_id="missing-service",
            features=("core",),
            title="Service",
            poll_intervals=poll_intervals,
            filters=MappingProxyType(
                {
                    "ignored_device_ids": (),
                    "allow_history_fallback": bool(coordinator.allow_history_fallback),
                }
            ),
            feature_flags=MappingProxyType({}),
            visible_device_ids=(),
            enabled_device_ids=(),
        )
    }

    coordinator._refresh_subentry_index = (  # type: ignore[assignment]
        lambda *args, **kwargs: None
    )

    coordinator._ensure_service_device_exists()

    assert fake_registry.created, (
        "Expected service device creation without subentry link"
    )
    payload = fake_registry.created[-1]
    assert payload["config_subentry_id"] is None
    assert payload["identifiers"] == {service_device_identifier(entry.entry_id)}


class _SingleOwnerRegistryWithCreate(SingleOwnerDeviceRegistry):
    """The shared single-owner double plus the one call it does not model.

    ``_ensure_service_device_exists`` returns early unless the registry offers
    ``async_get_or_create``, so without it the branch under test is never
    reached. Adding it here rather than to the shared helper keeps the change
    local to the one test that needs it; the ownership rules, which are the
    point, still come from the shared double.
    """

    def async_get_or_create(
        self,
        *,
        config_entry_id: str,
        identifiers: set[tuple[str, str]],
        **kwargs: Any,
    ) -> Any:
        existing = next(
            (
                device
                for device in self.devices.values()
                if identifiers & set(device.identifiers)
            ),
            None,
        )
        if existing is not None:
            return existing
        return self.add_device(
            identifiers=identifiers,
            config_entry_id=config_entry_id,
            config_subentry_id=kwargs.get("config_subentry_id"),
            name=kwargs.get("name"),
        )


def test_service_device_on_entry_root_is_moved_not_deleted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Healing a service device on the entry root must move it, not delete it.

    On Core 2026.8 a device sitting on the entry root has that entry as its
    single owner, so giving the entry up removes the device together with every
    entity attached to it. The healing branch reads as "correct the subentry"
    and must therefore state MOVE; a DETACH there is silent, plausible and
    destructive.

    Measured with a mutant: turning that one call into a DETACH fails exactly
    this test and nothing else, so it is the only thing standing between the
    branch and a deleted device. The nearby ``_detach_service_hub_link`` branch
    is *not* what this covers, and it cannot be: on a single-owner core the
    healing above always runs first and leaves no hub link behind, which makes
    that branch unreachable there. Its own move-instead-of-detach wording is
    forward-looking, not load-bearing today.
    """

    registry = _SingleOwnerRegistryWithCreate()
    monkeypatch.setattr(dr, "async_get", lambda _hass: registry)

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-root-svc")
    _prepare_coordinator_for_registry(coordinator, entry)
    registry.add_config_entry(
        entry.entry_id, {entry.service_subentry_id, entry.tracker_subentry_id}
    )
    service_device = registry.add_device(
        identifiers={service_device_identifier(entry.entry_id)},
        config_entry_id=entry.entry_id,
        config_subentry_id=None,
    )

    coordinator._ensure_service_device_exists()

    survivor = registry.async_get(service_device.id)
    assert survivor is not None, (
        "the service device was deleted; the branch used DETACH where the "
        "intent is MOVE"
    )
    assert survivor.config_subentry_id == entry.service_subentry_id
    assert (
        "remove_device",
        {"device_id": service_device.id},
    ) not in registry.operations

    # The operation sequence the planner derived, not just the end state
    # (``tests/AGENTS.md``, registry stub checklist, point 5). On a single-owner
    # core a MOVE is an update carrying both ``new_*`` keywords, and a DETACH
    # would be a ``remove_device``. Metadata on the same call is filtered out, so
    # nothing but the ownership half is pinned.
    #
    # What this does *not* separate, measured with a mutant: MOVE from ENSURE. On
    # a device whose current owner is known and different from the target, the
    # planner derives the same single operation for both. The two part ways only
    # when the current state is unknown, where ENSURE refuses. The intent that
    # matters here is DETACH, and that one the assertion does catch.
    ownership_ops = [
        (name, kwargs["new_config_entry_id"], kwargs["new_config_subentry_id"])
        for name, kwargs in registry.operations
    ]
    assert ownership_ops
    assert all(
        op == ("update_device", entry.entry_id, entry.service_subentry_id)
        for op in ownership_ops
    ), ownership_ops


def test_service_device_heals_config_subentry(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Service device healing should backfill its config_subentry_id."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-heal-service")
    _prepare_coordinator_for_registry(coordinator, entry)

    coordinator._ensure_service_device_exists()

    service_ident = service_device_identifier(entry.entry_id)
    service_entry = next(
        device
        for device in fake_registry.devices
        if service_ident in device.identifiers
    )
    service_entry.config_subentry_id = None
    service_entry.config_entries_subentries[entry.entry_id] = {None}

    fake_registry.updated.clear()
    coordinator._service_device_ready = False

    coordinator._ensure_service_device_exists()

    assert fake_registry.updated, "Expected device-registry healing to run"
    # End state, not keyword shape: which keywords carry the move is the
    # planner's business and differs by core version. What must hold is where
    # the device ends up, and that it ends up owned by us and nowhere else.
    assert service_entry.config_subentry_id == entry.service_subentry_id
    assert service_entry.config_entries_subentries[entry.entry_id] == {
        entry.service_subentry_id
    }
    assert entry.entry_id in service_entry.config_entries


def test_service_device_clears_missing_service_link(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Removing the service subentry cleans up stale registry metadata."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-vanished-service")
    _prepare_coordinator_for_registry(coordinator, entry)

    coordinator._ensure_service_device_exists()

    service_ident = service_device_identifier(entry.entry_id)
    service_subentry_id = entry.service_subentry_id
    assert service_subentry_id is not None

    service_entry = next(
        device
        for device in fake_registry.devices
        if service_ident in device.identifiers
    )
    assert service_entry.config_subentry_id == service_subentry_id
    service_subentry_ident = _service_subentry_identifier(entry)
    assert service_subentry_ident in service_entry.identifiers

    entry.subentries.pop(service_subentry_id, None)
    entry.service_subentry_id = None

    fake_registry.updated.clear()

    coordinator._service_device_ready = False
    coordinator._ensure_service_device_exists()

    service_meta = coordinator.get_subentry_metadata(key=SERVICE_SUBENTRY_KEY)

    assert service_meta is not None
    assert service_meta.config_subentry_id is not None
    expected_ident = (
        DOMAIN,
        f"{entry.entry_id}:{service_meta.config_subentry_id}:service",
    )

    assert service_entry.identifiers == {service_ident, expected_ident}
    assert service_entry.config_subentry_id == service_meta.config_subentry_id
    assert service_entry.config_entries_subentries.get(entry.entry_id) == {
        service_meta.config_subentry_id
    }


def test_service_device_skips_provisional_identifier(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Provisional service identifiers must not be written to the registry."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry_id = "entry-provisional"
    provisional_service_id = f"{entry_id}-{SERVICE_SUBENTRY_KEY}-provisional"
    tracker_subentry = ConfigSubentry(
        data=MappingProxyType(
            {"group_key": TRACKER_SUBENTRY_KEY, "visible_device_ids": []}
        ),
        subentry_type=SUBENTRY_TYPE_TRACKER,
        title="Trackers",
        unique_id=f"{entry_id}-tracker",
        subentry_id=_stable_subentry_id(entry_id, TRACKER_SUBENTRY_KEY),
    )
    service_subentry = ConfigSubentry(
        data=MappingProxyType({"group_key": SERVICE_SUBENTRY_KEY}),
        subentry_type=SUBENTRY_TYPE_SERVICE,
        title="Service",
        unique_id=f"{entry_id}-service",
        subentry_id=provisional_service_id,
    )
    entry = SimpleNamespace(
        entry_id=entry_id,
        title="Google Find My",
        data={},
        options={},
        subentries={
            service_subentry.subentry_id: service_subentry,
            tracker_subentry.subentry_id: tracker_subentry,
        },
        runtime_data=None,
        service_subentry_id=None,
        tracker_subentry_id=tracker_subentry.subentry_id,
    )

    _prepare_coordinator_for_registry(coordinator, entry)

    coordinator._ensure_service_device_exists()

    service_ident = service_device_identifier(entry_id)
    service_entry = next(
        device
        for device in fake_registry.devices
        if service_ident in device.identifiers
    )

    assert service_entry.config_subentry_id is None
    assert service_entry.identifiers == {service_ident}
    assert service_entry.config_entries_subentries.get(entry_id) == {None}

    created_payload = fake_registry.created[-1]
    assert created_payload["config_subentry_id"] is None


def test_tracker_device_skips_provisional_identifier(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Tracker registry updates must ignore provisional subentry identifiers."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry_id = "entry-provisional-tracker"
    provisional_tracker_id = f"{entry_id}-{TRACKER_SUBENTRY_KEY}-provisional"
    service_subentry = ConfigSubentry(
        data=MappingProxyType({"group_key": SERVICE_SUBENTRY_KEY}),
        subentry_type=SUBENTRY_TYPE_SERVICE,
        title="Service",
        unique_id=f"{entry_id}-service",
        subentry_id=_stable_subentry_id(entry_id, SERVICE_SUBENTRY_KEY),
    )
    tracker_subentry = ConfigSubentry(
        data=MappingProxyType(
            {"group_key": TRACKER_SUBENTRY_KEY, "visible_device_ids": []}
        ),
        subentry_type=SUBENTRY_TYPE_TRACKER,
        title="Trackers",
        unique_id=f"{entry_id}-tracker",
        subentry_id=provisional_tracker_id,
    )
    entry = SimpleNamespace(
        entry_id=entry_id,
        title="Google Find My",
        data={},
        options={},
        subentries={
            service_subentry.subentry_id: service_subentry,
            tracker_subentry.subentry_id: tracker_subentry,
        },
        runtime_data=None,
        service_subentry_id=service_subentry.subentry_id,
        tracker_subentry_id=None,
    )

    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "service-device-id"

    devices = [{"id": "device-1", "name": "Tracker"}]
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created == 0
    assert fake_registry.created == []
    assert not fake_registry.updated


def test_refresh_subentry_index_discards_provisional_ids(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Provisional subentry identifiers should not drive metadata caches."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry_id = "entry-provisional-metadata"
    provisional_service_id = f"{entry_id}-{SERVICE_SUBENTRY_KEY}-provisional"
    provisional_tracker_id = f"{entry_id}-{TRACKER_SUBENTRY_KEY}-provisional"
    service_subentry = ConfigSubentry(
        data=MappingProxyType({"group_key": SERVICE_SUBENTRY_KEY}),
        subentry_type=SUBENTRY_TYPE_SERVICE,
        title="Service",
        unique_id=f"{entry_id}-service",
        subentry_id=provisional_service_id,
    )
    tracker_subentry = ConfigSubentry(
        data=MappingProxyType(
            {"group_key": TRACKER_SUBENTRY_KEY, "visible_device_ids": []}
        ),
        subentry_type=SUBENTRY_TYPE_TRACKER,
        title="Trackers",
        unique_id=f"{entry_id}-tracker",
        subentry_id=provisional_tracker_id,
    )
    entry = SimpleNamespace(
        entry_id=entry_id,
        title="Google Find My",
        data={},
        options={},
        subentries={
            service_subentry.subentry_id: service_subentry,
            tracker_subentry.subentry_id: tracker_subentry,
        },
        runtime_data=None,
        service_subentry_id=None,
        tracker_subentry_id=None,
    )

    _prepare_coordinator_for_registry(coordinator, entry)

    coordinator._refresh_subentry_index()

    service_meta = coordinator.get_subentry_metadata(key=SERVICE_SUBENTRY_KEY)
    assert service_meta is not None
    assert service_meta.config_subentry_id is None
    assert service_meta.stable_identifier() == SERVICE_SUBENTRY_KEY

    tracker_meta = coordinator.get_subentry_metadata(key=TRACKER_SUBENTRY_KEY)
    assert tracker_meta is not None
    assert tracker_meta.config_subentry_id is None
    assert tracker_meta.stable_identifier() == TRACKER_SUBENTRY_KEY
    assert (
        coordinator.stable_subentry_identifier(key=TRACKER_SUBENTRY_KEY)
        == TRACKER_SUBENTRY_KEY
    )


def test_service_device_update_uses_add_config_entry_id(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Service device refreshes must link config entries via add_config_entry_id."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-88")
    _prepare_coordinator_for_registry(coordinator, entry)

    registry = fake_registry

    service_ident = service_device_identifier(entry.entry_id)
    existing = registry.async_get_or_create(  # type: ignore[attr-defined]
        config_entry_id=entry.entry_id,
        identifiers={service_ident},
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        name="Existing Hub",
        sw_version="1.0.0",
        entry_type=dr.DeviceEntryType.SERVICE,
        configuration_url="https://example.invalid",
        translation_key=None,
        translation_placeholders={},
        config_subentry_id=None,
    )

    coordinator._service_device_ready = True
    coordinator._service_device_id = existing.id

    registry.updated.clear()  # type: ignore[attr-defined]

    coordinator._ensure_service_device_exists()

    assert registry.updated, "Service device update should have been recorded"
    add_payload = next(
        payload
        for payload in registry.updated  # type: ignore[assignment]
        if payload["add_config_entry_id"] == entry.entry_id
    )
    assert add_payload["config_entry_id"] == entry.entry_id
    assert add_payload["config_subentry_id"] == entry.service_subentry_id

    mapping = existing.config_entries_subentries.get(entry.entry_id)
    assert mapping is not None
    assert entry.service_subentry_id in mapping
    assert None not in mapping


def test_service_device_preserves_user_defined_name(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """User-defined service device names should not be cleared during updates."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-99")
    _prepare_coordinator_for_registry(coordinator, entry)

    service_ident = service_device_identifier("entry-99")
    legacy_service = _FakeDeviceEntry(
        identifiers={service_ident},
        config_entry_id="entry-99",
        name="Custom Hub",
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        sw_version=INTEGRATION_VERSION,
        entry_type=dr.DeviceEntryType.SERVICE,
        translation_key=None,
        translation_placeholders=None,
        config_subentry_id=None,
    )
    legacy_service.name_by_user = "Custom Hub"
    fake_registry.devices.append(legacy_service)

    coordinator._ensure_service_device_exists()

    assert legacy_service.name == "Custom Hub"
    assert legacy_service.translation_key == SERVICE_DEVICE_TRANSLATION_KEY
    assert legacy_service.translation_placeholders == {}
    assert legacy_service.config_subentry_id == entry.service_subentry_id
    service_subentry_ident = _service_subentry_identifier(entry)
    assert legacy_service.identifiers == {service_ident, service_subentry_ident}
    assert fake_registry.updated
    metadata = next(
        payload
        for payload in fake_registry.updated
        if payload.get("translation_key") == SERVICE_DEVICE_TRANSLATION_KEY
    )
    assert metadata["translation_placeholders"] == {}
    assert metadata["config_subentry_id"] == entry.service_subentry_id


def test_service_device_detaches_hub_link_when_service_subentry_active(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Legacy hub links are removed once the service subentry is linked."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-77")
    _prepare_coordinator_for_registry(coordinator, entry)

    service_ident = service_device_identifier(entry.entry_id)
    service_subentry_ident = _service_subentry_identifier(entry)
    legacy_service = _FakeDeviceEntry(
        identifiers={service_ident},
        config_entry_id=entry.entry_id,
        name="Existing Hub",
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        sw_version=INTEGRATION_VERSION,
        entry_type=dr.DeviceEntryType.SERVICE,
        configuration_url="https://example.invalid",
        translation_key=None,
        translation_placeholders=None,
        config_subentry_id=None,
    )
    legacy_service.config_entries_subentries[entry.entry_id].add(
        entry.service_subentry_id
    )
    fake_registry.devices.append(legacy_service)

    coordinator._ensure_service_device_exists()

    mapping = legacy_service.config_entries_subentries.get(entry.entry_id)
    assert mapping == {entry.service_subentry_id}
    assert entry.entry_id in legacy_service.config_entries
    assert legacy_service.identifiers == {service_ident, service_subentry_ident}


def test_rebuild_flow_creates_devices_without_service_parent(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Safe-mode rebuild path recreates tracker devices without service parents."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-77")
    _prepare_coordinator_for_registry(coordinator, entry)

    # Simulate a safe-mode rebuild: service device removed, pending queue cleared.
    coordinator._service_device_ready = False
    coordinator._service_device_id = None

    devices = [{"id": "ghi789", "name": "Phone"}]
    coordinator.data = devices
    created = coordinator._ensure_registry_for_devices(
        devices=devices,
        ignored=set(),
    )

    assert created == 1
    metadata = fake_registry.created[0]
    assert metadata["via_device"] is None
    assert metadata["via_device_id"] is None
    tracker_meta = coordinator.get_subentry_metadata(key=TRACKER_SUBENTRY_KEY)

    assert tracker_meta is not None
    assert metadata["config_subentry_id"] == tracker_meta.config_subentry_id
    if fake_registry.updated:
        payload = fake_registry.updated[0]
        assert payload["config_subentry_id"] == tracker_meta.config_subentry_id


@pytest.mark.asyncio
async def test_relink_subentry_entities_repairs_mislinked_devices(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Entity healing re-links tracker/service entities to the correct devices."""

    entry = _build_entry_with_subentries("entry-heal")
    hass = SimpleNamespace(data={})

    service_device = service_device_stub(
        entry_id=entry.entry_id,
        service_subentry_id=entry.service_subentry_id,
        device_id="device-service",
    )

    tracker_device = SimpleNamespace(
        id="device-tracker",
        identifiers={
            (DOMAIN, f"{entry.entry_id}:{entry.tracker_subentry_id}:abc123"),
            (DOMAIN, f"{entry.entry_id}:abc123"),
            (DOMAIN, "abc123"),
        },
        config_entries={entry.entry_id},
        entry_type=None,
        config_subentry_id=entry.tracker_subentry_id,
    )

    class _DeviceRegistryStub:
        def __init__(self) -> None:
            self.devices = {
                service_device.id: service_device,
                tracker_device.id: tracker_device,
            }

        def async_get(self, device_id: str) -> Any | None:
            return self.devices.get(device_id)

        def async_get_device(self, *, identifiers: set[tuple[str, str]]) -> Any | None:
            for device in self.devices.values():
                device_idents = getattr(device, "identifiers", set())
                if identifiers & set(device_idents):
                    return device
            return None

    class _EntityRegistryStub:
        def __init__(self, entries: list[Any]) -> None:
            self.entities = {entry.entity_id: entry for entry in entries}
            self.updated: list[tuple[str, dict[str, Any]]] = []

        def async_entries_for_config_entry(
            self, config_entry_id: str
        ) -> tuple[Any, ...]:
            return tuple(
                entry
                for entry in self.entities.values()
                if getattr(entry, "config_entry_id", None) == config_entry_id
            )

        def async_update_entity(self, entity_id: str, **changes: Any) -> None:
            entry = self.entities[entity_id]
            if "device_id" in changes:
                entry.device_id = changes["device_id"]
            self.updated.append((entity_id, dict(changes)))

    tracker_entity = SimpleNamespace(
        entity_id="device_tracker.googlefindmy_tracker",
        domain="device_tracker",
        platform=DOMAIN,
        unique_id=f"{entry.entry_id}:{entry.tracker_subentry_id}:abc123",
        config_entry_id=entry.entry_id,
        device_id=service_device.id,
    )

    sensor_entity = SimpleNamespace(
        entity_id="sensor.googlefindmy_last_seen",
        domain="sensor",
        platform=DOMAIN,
        unique_id=(
            f"{DOMAIN}_{entry.entry_id}_{entry.tracker_subentry_id}_abc123_last_seen"
        ),
        config_entry_id=entry.entry_id,
        device_id=service_device.id,
    )

    legacy_sensor_entity = SimpleNamespace(
        entity_id="sensor.googlefindmy_legacy_last_seen",
        domain="sensor",
        platform=DOMAIN,
        unique_id=(f"{DOMAIN}_{entry.tracker_subentry_id}_abc123_last_seen"),
        config_entry_id=entry.entry_id,
        device_id=service_device.id,
    )

    stats_entity = SimpleNamespace(
        entity_id="sensor.googlefindmy_background_updates",
        domain="sensor",
        platform=DOMAIN,
        unique_id=(
            f"{DOMAIN}_{entry.entry_id}_{entry.service_subentry_id}_background_updates"
        ),
        config_entry_id=entry.entry_id,
        device_id=tracker_device.id,
    )

    binary_sensor_entity = SimpleNamespace(
        entity_id="binary_sensor.googlefindmy_polling",
        domain="binary_sensor",
        platform=DOMAIN,
        unique_id=f"{entry.entry_id}:{entry.service_subentry_id}:polling",
        config_entry_id=entry.entry_id,
        device_id=tracker_device.id,
    )

    entity_registry = _EntityRegistryStub(
        [
            tracker_entity,
            sensor_entity,
            legacy_sensor_entity,
            stats_entity,
            binary_sensor_entity,
        ]
    )
    device_registry = _DeviceRegistryStub()

    monkeypatch.setattr(dr, "async_get", lambda _hass: device_registry)
    monkeypatch.setattr(er, "async_get", lambda _hass: entity_registry)

    await _async_relink_subentry_entities(hass, entry)

    assert tracker_entity.device_id == tracker_device.id
    assert sensor_entity.device_id == tracker_device.id
    assert legacy_sensor_entity.device_id == tracker_device.id
    assert stats_entity.device_id == service_device.id
    assert binary_sensor_entity.device_id == service_device.id
    assert {entity_id for entity_id, _ in entity_registry.updated} == {
        tracker_entity.entity_id,
        sensor_entity.entity_id,
        legacy_sensor_entity.entity_id,
        stats_entity.entity_id,
        binary_sensor_entity.entity_id,
    }


@pytest.mark.asyncio
async def test_relink_helper_reassigns_buttons_and_trackers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shared relink helper moves button and tracker entities together."""

    entry = _build_entry_with_subentries("entry-shared")
    hass = SimpleNamespace(data={})

    service_device = service_device_stub(
        entry_id=entry.entry_id,
        service_subentry_id=entry.service_subentry_id,
        device_id="device-service",
    )

    tracker_device = SimpleNamespace(
        id="device-tracker",
        identifiers={
            (DOMAIN, f"{entry.entry_id}:{entry.tracker_subentry_id}:abc123"),
            (DOMAIN, f"{entry.entry_id}:abc123"),
            (DOMAIN, "abc123"),
        },
        config_entries={entry.entry_id},
        entry_type=None,
        config_subentry_id=entry.tracker_subentry_id,
    )

    class _DeviceRegistryStub:
        def __init__(self) -> None:
            self.devices = {
                service_device.id: service_device,
                tracker_device.id: tracker_device,
            }

        def async_get(self, device_id: str) -> Any | None:
            return self.devices.get(device_id)

        def async_get_device(self, *, identifiers: set[tuple[str, str]]) -> Any | None:
            for device in self.devices.values():
                device_idents = getattr(device, "identifiers", set())
                if identifiers & set(device_idents):
                    return device
            return None

    class _EntityRegistryStub:
        def __init__(self, entries: list[Any]) -> None:
            self.entities = {entry.entity_id: entry for entry in entries}
            self.updated: list[tuple[str, dict[str, Any]]] = []

        def async_entries_for_config_entry(
            self, config_entry_id: str
        ) -> tuple[Any, ...]:
            return tuple(
                entry
                for entry in self.entities.values()
                if getattr(entry, "config_entry_id", None) == config_entry_id
            )

        def async_update_entity(self, entity_id: str, **changes: Any) -> None:
            entry = self.entities[entity_id]
            if "device_id" in changes:
                entry.device_id = changes["device_id"]
            self.updated.append((entity_id, dict(changes)))

    button_entity = SimpleNamespace(
        entity_id="button.googlefindmy_play_sound",
        domain="button",
        platform=DOMAIN,
        unique_id=(
            f"{DOMAIN}_{entry.entry_id}:{entry.tracker_subentry_id}:abc123_play_sound"
        ),
        config_entry_id=entry.entry_id,
        device_id=service_device.id,
    )

    tracker_entity = SimpleNamespace(
        entity_id="device_tracker.googlefindmy_tracker",
        domain="device_tracker",
        platform=DOMAIN,
        unique_id=f"{entry.entry_id}:{entry.tracker_subentry_id}:abc123",
        config_entry_id=entry.entry_id,
        device_id=service_device.id,
    )

    sensor_entity = SimpleNamespace(
        entity_id="sensor.googlefindmy_last_seen",
        domain="sensor",
        platform=DOMAIN,
        unique_id=(
            f"{DOMAIN}_{entry.entry_id}_{entry.tracker_subentry_id}_abc123_last_seen"
        ),
        config_entry_id=entry.entry_id,
        device_id=service_device.id,
    )

    binary_sensor_entity = SimpleNamespace(
        entity_id="binary_sensor.googlefindmy_polling",
        domain="binary_sensor",
        platform=DOMAIN,
        unique_id=f"{entry.entry_id}:{entry.service_subentry_id}:polling",
        config_entry_id=entry.entry_id,
        device_id=tracker_device.id,
    )

    entity_registry = _EntityRegistryStub(
        [
            button_entity,
            tracker_entity,
            sensor_entity,
            binary_sensor_entity,
        ]
    )
    device_registry = _DeviceRegistryStub()

    monkeypatch.setattr(dr, "async_get", lambda _hass: device_registry)
    monkeypatch.setattr(er, "async_get", lambda _hass: entity_registry)

    await _async_relink_button_devices(hass, entry)
    await _async_relink_subentry_entities(hass, entry)

    assert button_entity.device_id == tracker_device.id
    assert tracker_entity.device_id == tracker_device.id
    assert sensor_entity.device_id == tracker_device.id
    assert binary_sensor_entity.device_id == service_device.id
    assert {entity_id for entity_id, _ in entity_registry.updated} == {
        button_entity.entity_id,
        tracker_entity.entity_id,
        sensor_entity.entity_id,
        binary_sensor_entity.entity_id,
    }


class _RelinkEntityRegistryStub:
    """Minimal entity registry for the relink scoping tests below."""

    def __init__(self, entries: list[Any]) -> None:
        self.entities = {entry.entity_id: entry for entry in entries}
        self.updated: list[tuple[str, dict[str, Any]]] = []

    def async_entries_for_config_entry(self, config_entry_id: str) -> tuple[Any, ...]:
        return tuple(
            entry
            for entry in self.entities.values()
            if getattr(entry, "config_entry_id", None) == config_entry_id
        )

    def async_update_entity(self, entity_id: str, **changes: Any) -> None:
        entry = self.entities[entity_id]
        if "device_id" in changes:
            entry.device_id = changes["device_id"]
        self.updated.append((entity_id, dict(changes)))


@pytest.mark.asyncio
async def test_relink_ignores_a_device_owned_by_a_foreign_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tracker identifier under someone else's entry is not a hit.

    This is the documented behaviour of the narrowing AP-16 introduced: the
    relink pass resolves through ``resolve_device_by_identifiers``, which asks
    the registry for *our* entry's device.  A device carrying the same
    identifier under a different config entry -- the state a half-finished
    migration leaves behind -- is no answer, so the entity keeps its current
    device rather than being moved onto a stranger's.

    Green on the previous state as well, where a post-filter at the call site
    discarded the same device: a regression guard for the outcome. The test
    that shows the *difference* is the one below.
    """

    entry = _build_entry_with_subentries("entry-scope")
    hass = SimpleNamespace(data={})

    dev_reg = SingleOwnerDeviceRegistry()
    dev_reg.add_config_entry(entry.entry_id, {entry.tracker_subentry_id})
    dev_reg.add_config_entry("foreign-entry", set())

    service_device = dev_reg.add_device(
        identifiers={(DOMAIN, f"integration_{entry.entry_id}")},
        config_entry_id=entry.entry_id,
        config_subentry_id=entry.service_subentry_id,
        name="Service",
    )
    # The tracker identifier exists, but under a config entry that is not ours.
    foreign_device = dev_reg.add_device(
        identifiers={(DOMAIN, "abc123")},
        config_entry_id="foreign-entry",
        name="Someone else's tracker",
    )

    tracker_entity = SimpleNamespace(
        entity_id="device_tracker.googlefindmy_tracker",
        domain="device_tracker",
        platform=DOMAIN,
        unique_id=f"{entry.entry_id}:{entry.tracker_subentry_id}:abc123",
        config_entry_id=entry.entry_id,
        device_id=service_device.id,
    )
    ent_reg = _RelinkEntityRegistryStub([tracker_entity])

    monkeypatch.setattr(dr, "async_get", lambda _hass: dev_reg)
    monkeypatch.setattr(er, "async_get", lambda _hass: ent_reg)

    await _async_relink_subentry_entities(hass, entry)

    assert tracker_entity.device_id == service_device.id
    assert ent_reg.updated == []
    assert dev_reg.async_get(foreign_device.id) is not None
    assert dev_reg.async_get(foreign_device.id).config_entry_id == "foreign-entry"


@pytest.mark.asyncio
async def test_relink_finds_our_device_when_a_foreign_one_shares_the_identifier(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Our device wins even when a foreign one carries the same identifier first.

    The counterpart to the test above, and the reason the narrowing is not a
    loss.  The shape AP-16 replaced searched by identifier alone, took the first
    match and only then checked ownership, discarding it -- so a second device
    carrying the same identifier under *our* entry was never reached.  Asking
    the registry per entry has no such order dependency.
    """

    entry = _build_entry_with_subentries("entry-scope2")
    hass = SimpleNamespace(data={})

    dev_reg = SingleOwnerDeviceRegistry()
    dev_reg.add_config_entry(entry.entry_id, {entry.tracker_subentry_id})
    dev_reg.add_config_entry("foreign-entry", set())

    service_device = dev_reg.add_device(
        identifiers={(DOMAIN, f"integration_{entry.entry_id}")},
        config_entry_id=entry.entry_id,
        config_subentry_id=entry.service_subentry_id,
        name="Service",
    )
    # Added first on purpose: it is the one an identifier-only scan would hit.
    dev_reg.add_device(
        identifiers={(DOMAIN, "abc123")},
        config_entry_id="foreign-entry",
        name="Someone else's tracker",
    )
    our_tracker = dev_reg.add_device(
        identifiers={(DOMAIN, "abc123")},
        config_entry_id=entry.entry_id,
        config_subentry_id=entry.tracker_subentry_id,
        name="Our tracker",
    )

    tracker_entity = SimpleNamespace(
        entity_id="device_tracker.googlefindmy_tracker",
        domain="device_tracker",
        platform=DOMAIN,
        unique_id=f"{entry.entry_id}:{entry.tracker_subentry_id}:abc123",
        config_entry_id=entry.entry_id,
        device_id=service_device.id,
    )
    ent_reg = _RelinkEntityRegistryStub([tracker_entity])

    monkeypatch.setattr(dr, "async_get", lambda _hass: dev_reg)
    monkeypatch.setattr(er, "async_get", lambda _hass: ent_reg)

    await _async_relink_subentry_entities(hass, entry)

    assert tracker_entity.device_id == our_tracker.id
    assert [entity_id for entity_id, _ in ent_reg.updated] == [tracker_entity.entity_id]


@pytest.mark.asyncio
async def test_relink_does_not_adopt_a_foreign_legacy_service_device(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The service-device fallback scan stays inside this config entry.

    The scan walks the whole registry because a service device may still carry
    the unscoped legacy identifier ``(DOMAIN, "integration")``. That identifier
    is precisely the one another entry may still carry too, so the ownership
    filter is what keeps the scan from adopting a stranger's service device and
    re-parenting this entry's entities onto it.

    Green on the previous state as well -- the same filter was there, spelled
    ``entry_id not in device.config_entries``. A regression guard for the
    rewrite, not proof of a new property.
    """

    entry = _build_entry_with_subentries("entry-fallback")
    hass = SimpleNamespace(data={})

    dev_reg = SingleOwnerDeviceRegistry()
    dev_reg.add_config_entry(entry.entry_id, {entry.tracker_subentry_id})
    dev_reg.add_config_entry("foreign-entry", set())

    # Only the foreign entry has a service device, and it carries the legacy
    # unscoped identifier that ``_device_is_service_device`` accepts.
    foreign_service = dev_reg.add_device(
        identifiers={(DOMAIN, "integration")},
        config_entry_id="foreign-entry",
        name="Foreign service",
    )
    our_tracker = dev_reg.add_device(
        identifiers={(DOMAIN, "abc123")},
        config_entry_id=entry.entry_id,
        config_subentry_id=entry.tracker_subentry_id,
        name="Our tracker",
    )

    service_entity = SimpleNamespace(
        entity_id="binary_sensor.googlefindmy_polling",
        domain="binary_sensor",
        platform=DOMAIN,
        unique_id=f"{entry.entry_id}:{entry.service_subentry_id}:polling",
        config_entry_id=entry.entry_id,
        device_id=our_tracker.id,
    )
    ent_reg = _RelinkEntityRegistryStub([service_entity])

    monkeypatch.setattr(dr, "async_get", lambda _hass: dev_reg)
    monkeypatch.setattr(er, "async_get", lambda _hass: ent_reg)

    await _async_relink_subentry_entities(hass, entry)

    assert service_entity.device_id != foreign_service.id
    assert [
        entity_id
        for entity_id, changes in ent_reg.updated
        if changes.get("device_id") == foreign_service.id
    ] == []


@pytest.mark.asyncio
async def test_button_relink_refuses_a_service_device_as_tracker_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A button never lands on the service device, even if it matches the id.

    ``_resolve_button_target`` asks the lookup with ``allow_service=False``. The
    case that makes the flag load-bearing is a service device that also carries
    a tracker identifier -- a state a half-finished migration can leave behind.
    Without the flag the button would be re-parented onto the service device and
    the play/locate action would address the wrong thing.

    The flag is unchanged by AP-16, so this is green on the previous state too.
    It is here because the rewrite of ``lookup_device`` moved the code the flag
    guards, and nothing else asserted it.
    """

    entry = _build_entry_with_subentries("entry-button")
    hass = SimpleNamespace(data={})

    dev_reg = SingleOwnerDeviceRegistry()
    dev_reg.add_config_entry(
        entry.entry_id, {entry.tracker_subentry_id, entry.service_subentry_id}
    )
    # One device, both roles: the service identifier and a tracker identifier.
    service_device = dev_reg.add_device(
        identifiers={
            (DOMAIN, f"integration_{entry.entry_id}"),
            (DOMAIN, "abc123"),
        },
        config_entry_id=entry.entry_id,
        config_subentry_id=entry.service_subentry_id,
        name="Service",
    )

    button_entity = SimpleNamespace(
        entity_id="button.googlefindmy_locate",
        domain="button",
        platform=DOMAIN,
        unique_id=(
            f"{DOMAIN}_{entry.entry_id}:{entry.tracker_subentry_id}:abc123_locate"
        ),
        config_entry_id=entry.entry_id,
        device_id=None,
    )
    ent_reg = _RelinkEntityRegistryStub([button_entity])

    monkeypatch.setattr(dr, "async_get", lambda _hass: dev_reg)
    monkeypatch.setattr(er, "async_get", lambda _hass: ent_reg)

    await _async_relink_button_devices(hass, entry)

    assert button_entity.device_id != service_device.id
    assert ent_reg.updated == []


def test_service_device_stale_service_link_is_detached_by_a_move(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """A service link the entry no longer knows is detached, never bare-removed.

    Codecov finding on PR #1274: the detach arm of the service-device sync was
    rewritten by the migration and had no test on either side of it. The device
    sits on a service subentry the entry has since replaced; the coordinator
    cannot resolve a current service subentry, so the sync moves the device to
    the entry root and names the stale link as the one to detach.
    """

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-stale-service-link")
    _prepare_coordinator_for_registry(coordinator, entry)

    coordinator._ensure_service_device_exists()
    service_ident = service_device_identifier(entry.entry_id)
    service_entry = next(
        device
        for device in fake_registry.devices
        if service_ident in device.identifiers
    )
    stale_id = entry.service_subentry_id
    assert stale_id is not None
    assert service_entry.config_entries_subentries[entry.entry_id] == {stale_id}

    # The entry now names a service subentry the registry has not caught up
    # with; the sync defers it and is left with no current service subentry.
    entry.service_subentry_id = "service-not-yet-in-registry"
    fake_registry.updated.clear()
    coordinator._service_device_ready = False

    coordinator._ensure_service_device_exists()

    assert fake_registry.updated, "the stale link must be rewritten, not left alone"
    payload = fake_registry.updated[-1]
    assert payload["device_id"] == service_entry.id
    assert stale_id not in service_entry.config_entries_subentries[entry.entry_id]
    assert None in service_entry.config_entries_subentries[entry.entry_id]
    assert service_entry.config_subentry_id is None


def test_service_device_hub_link_survives_the_move_on_a_legacy_core_and_is_detached(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """Legacy counterpart of ``test_service_device_on_entry_root_is_moved_not_deleted``.

    Below Core 2026.8 ``add_config_subentry_id`` is a set union
    (``device_registry.py``, the ``elif add_config_subentry_id not in ...``
    arm, and the ``_FakeDeviceRegistry`` double mirrors that), so a plain add
    would leave a root-linked service device with ``{None, subentry}``. The
    healing step must therefore name the hub link as the one to detach in the
    very same MOVE, and it must not fall back to a bare removal. Measured
    while writing this: the healing branch is what runs here, the later
    ``_detach_service_hub_link`` branch is not reached on this core either.
    """

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-legacy-root-svc")
    _prepare_coordinator_for_registry(coordinator, entry)

    service_ident = service_device_identifier(entry.entry_id)
    existing_service = _FakeDeviceEntry(
        identifiers={service_ident, _service_subentry_identifier(entry)},
        config_entry_id=entry.entry_id,
        name=None,
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        sw_version=INTEGRATION_VERSION,
        entry_type=dr.DeviceEntryType.SERVICE,
        translation_key=SERVICE_DEVICE_TRANSLATION_KEY,
        translation_placeholders={},
        config_subentry_id=None,
    )
    assert existing_service.config_entries_subentries[entry.entry_id] == {None}
    fake_registry.devices.append(existing_service)

    coordinator._ensure_service_device_exists()

    assert existing_service in fake_registry.devices, "the device was deleted"
    assert existing_service.config_entries_subentries[entry.entry_id] == {
        entry.service_subentry_id
    }
    assert existing_service.config_subentry_id == entry.service_subentry_id
    detaches = [
        payload
        for payload in fake_registry.updated
        if payload.get("remove_config_entry_id") == entry.entry_id
        and payload.get("remove_config_subentry_id") is None
        and "remove_config_subentry_id" in payload
    ]
    assert len(detaches) == 1, fake_registry.updated
    assert detaches[0]["add_config_subentry_id"] == entry.service_subentry_id


def test_service_device_update_retries_without_translation_when_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A registry that rejects translation kwargs on update gets a second, bare write.

    The create-path rejection is covered by
    ``test_service_device_translation_rejection_is_fatal``; this is the update
    path of the same double, where the sync retries without the translation
    keys and marks the registry as not supporting them before the backfill
    through ``async_get_or_create`` raises for the same reason.
    """

    _FakeDeviceEntry._counter = 0
    if not hasattr(dr, "DeviceEntryType"):
        monkeypatch.setattr(
            dr,
            "DeviceEntryType",
            SimpleNamespace(SERVICE="service"),
            raising=False,
        )
    registry = _TranslationRejectingRegistry()
    monkeypatch.setattr(dr, "async_get", lambda _hass: registry)

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-translation-update")
    _prepare_coordinator_for_registry(coordinator, entry)

    service_ident = service_device_identifier(entry.entry_id)
    existing_service = _FakeDeviceEntry(
        identifiers={service_ident, _service_subentry_identifier(entry)},
        config_entry_id=entry.entry_id,
        name=None,
        manufacturer=SERVICE_DEVICE_MANUFACTURER,
        model=SERVICE_DEVICE_MODEL,
        sw_version=INTEGRATION_VERSION,
        entry_type=dr.DeviceEntryType.SERVICE,
        translation_key=None,
        translation_placeholders=None,
        config_subentry_id=entry.service_subentry_id,
    )
    registry.devices.append(existing_service)
    # The signature probe said yes (cached), the call says no: that is the
    # gap the retry exists for.
    coordinator._device_registry_supports_translation_update = True

    with pytest.raises(TypeError):
        coordinator._ensure_service_device_exists()

    assert registry.update_attempts == [
        {"has_translation_key": True, "has_translation_placeholders": True},
        {"has_translation_key": False, "has_translation_placeholders": False},
    ]
    assert coordinator._device_registry_supports_translation_update is False


def test_fast_pair_row_creates_a_registry_device(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    """The row of a Fast Pair entry (type 5) becomes a device like a tracker row."""

    listing = DeviceUpdate_pb2.DevicesList.FromString(
        fastpair_wire.devices_list(fastpair_wire.fast_pair_entry())
    )
    devices = decoder.get_devices_with_location(listing)
    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries("entry-fp")
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator.data = devices

    created = coordinator._ensure_registry_for_devices(devices=devices, ignored=set())

    assert created == 1
    assert fake_registry.created[0]["identifiers"] == {
        (DOMAIN, f"entry-fp:{fastpair_wire.FAST_PAIR_ID}")
    }


# --- Device names: list name, locate answer, model, type translation key ---

_NAME_ID = fastpair_wire.FAST_PAIR_ID
_NAME = fastpair_wire.FAST_PAIR_NAME
_MODEL_NAME = "EX-1234"
_PLACEHOLDER_NAME = "Google Find My Device"


def _name_coordinator(entry_id: str = "entry-names") -> GoogleFindMyCoordinator:
    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    entry = _build_entry_with_subentries(entry_id)
    _prepare_coordinator_for_registry(coordinator, entry)
    coordinator._service_device_id = "svc-device-names"
    return coordinator


def _name_row(
    *,
    name: str = "",
    name_from_model: str | None = None,
    device_type: int | None = fastpair_wire.DEVICE_TYPE_EARBUDS,
) -> dict[str, Any]:
    return {
        "id": _NAME_ID,
        "device_id": _NAME_ID,
        "name": name,
        "name_from_model": name_from_model,
        "device_type": device_type,
    }


def _sync_names(
    coordinator: GoogleFindMyCoordinator, row: dict[str, Any]
) -> dict[str, Any]:
    coordinator.data = [row]
    coordinator._ensure_registry_for_devices(devices=[row], ignored=set())
    return row


def _existing_device(
    registry: _FakeDeviceRegistry,
    coordinator: GoogleFindMyCoordinator,
    name: str,
) -> _FakeDeviceEntry:
    entry = coordinator.config_entry
    device = _FakeDeviceEntry(
        identifiers={(DOMAIN, f"{entry.entry_id}:{_NAME_ID}")},
        config_entry_id=entry.entry_id,
        name=name,
        manufacturer="Google",
        model="Find My Device",
        config_subentry_id=entry.tracker_subentry_id,
    )
    registry.devices.append(device)
    return device


def _device_info_fields(device: dict[str, Any]) -> dict[str, Any]:
    entity = GoogleFindMyDeviceEntity(
        cast(Any, SimpleNamespace(config_entry=None, data=[])),
        device,
        subentry_key=TRACKER_SUBENTRY_KEY,
        subentry_identifier="tracker-subentry",
    )
    info = entity.device_info
    return dict(info) if isinstance(info, dict) else dict(vars(info))


def _outcome_of(func: Any, *args: Any, **kwargs: Any) -> Any:
    """Call ``func`` and return its result, or the raised exception as a value."""
    try:
        return func(*args, **kwargs)
    except Exception as err:  # noqa: BLE001 - the test inspects the failure as a value
        return err


def test_list_name_names_a_new_device(fake_registry: _FakeDeviceRegistry) -> None:
    coordinator = _name_coordinator()
    _sync_names(coordinator, _name_row(name=_NAME, name_from_model=_MODEL_NAME))

    assert [item["name"] for item in fake_registry.created] == [_NAME]
    assert fake_registry.created[0]["translation_key"] is None


def test_locate_answer_name_applies_at_the_next_sync(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    coordinator = _name_coordinator()
    _sync_names(coordinator, _name_row())
    assert [item["name"] for item in fake_registry.created] == [None]
    assert fake_registry.created[0]["translation_key"] == "fmdn_device_earbuds"

    # The name of a locate answer reaches the name cache (``update_device_cache``).
    coordinator._device_names = {_NAME_ID: _NAME}
    _sync_names(coordinator, _name_row())

    assert len(fake_registry.devices) == 1
    assert fake_registry.devices[0].name == _NAME


def test_model_names_a_new_device_without_list_name(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    coordinator = _name_coordinator()
    _sync_names(coordinator, _name_row(name_from_model=_MODEL_NAME))

    assert [item["name"] for item in fake_registry.created] == [_MODEL_NAME]
    assert fake_registry.created[0]["translation_key"] is None


@pytest.mark.parametrize(
    ("device_type", "translation_key"),
    [
        pytest.param(
            fastpair_wire.DEVICE_TYPE_EARBUDS, "fmdn_device_earbuds", id="earbuds"
        ),
        pytest.param(0, "fmdn_device_generic", id="generic"),
    ],
)
def test_nameless_new_device_gets_type_translation_key(
    fake_registry: _FakeDeviceRegistry, device_type: int, translation_key: str
) -> None:
    coordinator = _name_coordinator()
    _sync_names(coordinator, _name_row(device_type=device_type))

    assert len(fake_registry.created) == 1
    assert fake_registry.created[0]["translation_key"] == translation_key
    assert fake_registry.created[0]["name"] is None


def test_existing_device_keeps_its_name_without_source(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    coordinator = _name_coordinator()
    device = _existing_device(fake_registry, coordinator, _NAME)
    row = _sync_names(coordinator, _name_row())

    assert device.name == _NAME
    assert all("name" not in item for item in fake_registry.updated)
    assert "name" not in _device_info_fields(row)


def test_user_name_survives_a_new_list_name(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    coordinator = _name_coordinator()
    device = _existing_device(fake_registry, coordinator, "Old Buds")
    device.name_by_user = "My Buds"
    _sync_names(coordinator, _name_row(name="New Buds"))

    assert device.name == "New Buds"
    assert device.name_by_user == "My Buds"


def test_placeholder_list_name_is_ignored(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    new_coordinator = _name_coordinator("entry-placeholder-new")
    _sync_names(new_coordinator, _name_row(name=_PLACEHOLDER_NAME))
    old_coordinator = _name_coordinator("entry-placeholder-old")
    device = _existing_device(fake_registry, old_coordinator, _NAME)
    _sync_names(old_coordinator, _name_row(name=_PLACEHOLDER_NAME))

    assert [item["name"] for item in fake_registry.created] == [None]
    assert device.name == _NAME


def test_device_id_never_becomes_a_name(fake_registry: _FakeDeviceRegistry) -> None:
    coordinator = _name_coordinator()
    # What the polling path used to cache for a device listed without a name.
    coordinator._device_names = {_NAME_ID: _NAME_ID}
    row = _sync_names(coordinator, _name_row())

    assert [item["name"] for item in fake_registry.created] == [None]
    assert _device_info_fields(row).get("name") != _NAME_ID


def test_model_never_renames_an_existing_device(
    fake_registry: _FakeDeviceRegistry,
) -> None:
    coordinator = _name_coordinator()
    device = _existing_device(fake_registry, coordinator, _NAME)
    _sync_names(coordinator, _name_row(name_from_model=_MODEL_NAME))

    assert device.name == _NAME


def test_registry_without_translation_key_gets_no_title_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = _TranslationRejectingRegistry()
    monkeypatch.setattr(dr, "async_get", lambda _hass: registry)
    coordinator = _name_coordinator()
    coordinator.data = [_name_row()]

    outcome = _outcome_of(
        coordinator._ensure_registry_for_devices, devices=[_name_row()], ignored=set()
    )

    assert isinstance(outcome, TypeError)
    assert registry.create_attempts
    assert all(attempt["has_translation_key"] for attempt in registry.create_attempts)
    assert registry.devices == []
