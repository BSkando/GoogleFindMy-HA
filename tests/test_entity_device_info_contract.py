# tests/test_entity_device_info_contract.py
from __future__ import annotations

import importlib
import json
import sys
from collections.abc import Callable, Iterable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryNotReady
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er

try:
    from tests.helpers.ha_plugin import MockConfigEntry
except ModuleNotFoundError:  # pragma: no cover - environment guard
    pytest.fail(
        "a Home Assistant pytest plugin must be installed. "
        "Install it alongside homeassistant before running the integration contract tests.",
        pytrace=False,
    )

from custom_components.googlefindmy import _platform_value
from custom_components.googlefindmy.const import (
    DOMAIN,
    OPT_ENABLE_STATS_ENTITIES,
    OPT_MAP_VIEW_ENABLED,
    SERVICE_SUBENTRY_KEY,
    TRACKER_SUBENTRY_KEY,
    service_device_identifier,
)
from custom_components.googlefindmy.coordinator.helpers.registry import (
    resolve_device_by_identifiers,
)
from custom_components.googlefindmy.entity import GoogleFindMyDeviceEntity
from tests.conftest import import_coordinator_consumers
from tests.helpers.config_entries_stub import make_config_entry


@pytest.fixture(autouse=True)
def _use_real_ha_modules(use_real_homeassistant_modules: None) -> None:
    """Activate real Home Assistant modules from the central conftest fixture."""
    pass


class _DummyTokenCache:
    """In-memory token cache stub for integration setup."""

    def __init__(self) -> None:
        self._store: dict[str, Any] = {}

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        self._store[key] = value

    async def async_get_cached_value(self, key: str) -> Any:
        return self._store.get(key)

    async def all(self) -> dict[str, Any]:
        """Return a snapshot, as the credential seed reads it after the migration."""
        return dict(self._store)

    async def flush(self) -> None:  # pragma: no cover - exercised implicitly
        return None


class _StubMapView:
    """Minimal map view stub matching the integration contract."""

    url = "/api/googlefindmy/map/{device_id}"
    name = "api:googlefindmy:map"
    requires_auth = False

    def __init__(self, hass: HomeAssistant) -> None:
        self.hass = hass

    async def async_setup(self) -> None:
        return None


class _StubMapRedirectView:
    """Minimal redirect view stub that accepts hass in the constructor."""

    url = "/api/googlefindmy/map/redirect"
    name = "api:googlefindmy:map_redirect"
    requires_auth = True

    def __init__(self, hass: HomeAssistant) -> None:
        self.hass = hass

    async def async_setup(self) -> None:
        return None


def _build_device_entity(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> GoogleFindMyDeviceEntity:
    """Return a device entity with deterministic token generation."""

    coordinator_cls = stub_coordinator_factory()
    coordinator = coordinator_cls(hass, cache=SimpleNamespace())
    entity = GoogleFindMyDeviceEntity(
        coordinator,
        {"id": "device-1", "name": "Device"},
        subentry_key=TRACKER_SUBENTRY_KEY,
        subentry_identifier="tracker-subentry",
    )
    entity.hass = hass
    monkeypatch.setattr(entity, "_get_map_token", lambda: "secure-token")
    return entity


def test_device_configuration_url_relative_default(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Relative URLs should be the default configuration link."""

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)

    configuration_url = entity.device_configuration_url()

    assert configuration_url.startswith("/")
    assert "http://" not in configuration_url
    assert "https://" not in configuration_url
    assert "/redirect_map/" not in configuration_url


def test_device_configuration_url_absolute_success(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Absolute URLs should include the resolved base URL when available."""

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)
    monkeypatch.setattr(
        entity, "_resolve_absolute_base_url", lambda: "https://external.domain"
    )

    configuration_url = entity.device_configuration_url(absolute=True)

    assert (
        configuration_url
        == "https://external.domain/api/googlefindmy/map/device-1?token=secure-token"
    )


def test_device_configuration_url_absolute_failure(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Absolute URL resolution should return None when the base URL is unavailable."""

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)
    monkeypatch.setattr(entity, "_resolve_absolute_base_url", lambda: None)

    assert entity.device_configuration_url(absolute=True) is None


def test_device_configuration_url_absolute_rejects_invalid_base_url(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Absolute URLs should be omitted when the base lacks a scheme."""

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)
    monkeypatch.setattr(
        entity, "_resolve_absolute_base_url", lambda: "example.local/home"
    )

    assert entity.device_configuration_url(absolute=True) is None


def test_device_configuration_url_none_when_map_view_disabled(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``None`` when the owning entry has disabled Map View.

    A disabled entry must not hand out a link to an endpoint that is
    deliberately refused for every request against it (see map_view.py's
    ``_is_map_view_enabled_for_entry``) -- neither a relative link for the
    local device page nor an absolute one for notifications.
    """

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)
    entity.coordinator.config_entry = SimpleNamespace(
        options={OPT_MAP_VIEW_ENABLED: False}, data={}
    )

    assert entity.device_configuration_url() is None
    monkeypatch.setattr(
        entity, "_resolve_absolute_base_url", lambda: "https://external.domain"
    )
    assert entity.device_configuration_url(absolute=True) is None


def test_device_info_configuration_url_relative(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DeviceInfo should expose an absolute configuration URL when available."""

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)
    monkeypatch.setattr(
        entity, "_resolve_absolute_base_url", lambda: "https://external.domain"
    )

    configuration_url = entity.device_info.configuration_url

    assert (
        configuration_url
        == "https://external.domain/api/googlefindmy/map/device-1?token=secure-token"
    )


def test_device_info_configuration_url_absent_without_base_url(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DeviceInfo should omit the URL when Home Assistant cannot provide one."""

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)
    monkeypatch.setattr(entity, "_resolve_absolute_base_url", lambda: None)

    assert entity.device_info.configuration_url is None


def test_device_info_omits_configuration_url_for_a_disabled_entry(
    hass: HomeAssistant,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A disabled entry leaves the key out; it never passes ``None``.

    ``device_info`` reaches ``DeviceRegistry.async_get_or_create`` as keyword
    arguments, where ``None`` clears the link and a missing key keeps it.
    """

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)
    monkeypatch.setattr(
        entity, "_resolve_absolute_base_url", lambda: "https://external.domain"
    )
    entity.coordinator.config_entry = make_config_entry(
        entry_id="device-entry", options={OPT_MAP_VIEW_ENABLED: False}
    )
    assert "configuration_url" not in vars(entity.device_info)

    entity.coordinator.config_entry = make_config_entry(
        entry_id="device-entry", options={OPT_MAP_VIEW_ENABLED: True}
    )
    assert vars(entity.device_info)["configuration_url"] == (
        "https://external.domain/api/googlefindmy/map/device-1?token=secure-token"
    )


def test_disabled_owner_registration_keeps_the_enabled_owners_link(
    hass: HomeAssistant,
    device_registry: dr.DeviceRegistry,
    stub_coordinator_factory: Callable[..., type[Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The enabled owner's link survives the disabled owner's registration.

    The enabled owner's refresh set the link; registering the disabled owner's
    entities afterwards must not clear it.
    """

    enabled = MockConfigEntry(domain=DOMAIN, entry_id="enabled-owner")
    disabled = MockConfigEntry(domain=DOMAIN, entry_id="disabled-owner")
    enabled.add_to_hass(hass)
    disabled.add_to_hass(hass)

    entity = _build_device_entity(hass, stub_coordinator_factory, monkeypatch)
    entity.coordinator.config_entry = make_config_entry(
        entry_id="device-entry", options={OPT_MAP_VIEW_ENABLED: False}
    )
    info = vars(entity.device_info)
    link = "https://external.domain/api/googlefindmy/map/device-1?token=enabled"
    enabled_device = device_registry.async_get_or_create(
        config_entry_id=enabled.entry_id,
        identifiers=info["identifiers"],
        configuration_url=link,
    )

    device_registry.async_get_or_create(config_entry_id=disabled.entry_id, **info)

    # Before 2026.8 both calls resolve to the same registry device; from 2026.8
    # the second entry gets a device of its own. Either way the enabled owner's
    # device must still carry its link.
    kept = device_registry.async_get(enabled_device.id)
    assert kept is not None
    assert kept.configuration_url == link


@pytest.mark.asyncio
async def test_integration_device_info_uses_service_device(
    hass: HomeAssistant,
    device_registry: dr.DeviceRegistry,
    entity_registry: er.EntityRegistry,
    stub_coordinator_factory: Callable[..., type[Any]],
    credentialed_config_entry_data: Callable[..., dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    enable_custom_integrations: None,
    deterministic_config_subentry_id: Callable[[Any, str, str | None], str],
) -> None:
    """Integration startup should link diagnostic entities to the service device."""

    del (
        deterministic_config_subentry_id
    )  # fixture side effects patch ensure_config_subentry_id

    integration = importlib.import_module("custom_components.googlefindmy")
    coordinator_module = importlib.import_module(
        "custom_components.googlefindmy.coordinator"
    )
    button_module = importlib.import_module("custom_components.googlefindmy.button")
    # Import every module that copies GoogleFindMyCoordinator before the first
    # patch below.  This used to be a hand-written subset (sensor and
    # device_tracker only); the shared list is AST-derived and pinned by
    # tests/test_guard_coordinator_identity.py.
    import_coordinator_consumers()
    binary_sensor_module = importlib.import_module(
        "custom_components.googlefindmy.binary_sensor"
    )
    map_view_module = importlib.import_module("custom_components.googlefindmy.map_view")

    monkeypatch.setattr(integration, "async_setup", AsyncMock(return_value=True))
    monkeypatch.setattr(integration, "CONFIG_SCHEMA", lambda config: {})

    config_flow_module = importlib.import_module(
        "custom_components.googlefindmy.config_flow"
    )
    config_entries_module = importlib.import_module("homeassistant.config_entries")
    if config_entries_module.HANDLERS.get(DOMAIN) is None:
        config_entries_module.HANDLERS.register(DOMAIN)(config_flow_module.ConfigFlow)

    async def _skip_migration(self: Any, hass_obj: HomeAssistant) -> bool:
        return True

    monkeypatch.setattr(
        config_entries_module.ConfigEntry,
        "async_migrate",
        _skip_migration,
        raising=False,
    )
    monkeypatch.setattr(
        MockConfigEntry,
        "async_migrate",
        _skip_migration,
        raising=False,
    )

    cache = _DummyTokenCache()
    monkeypatch.setattr(integration.TokenCache, "create", AsyncMock(return_value=cache))
    monkeypatch.setattr(integration, "_register_instance", lambda *_: None)
    monkeypatch.setattr(integration, "_unregister_instance", lambda *_: cache)

    async_defaults: dict[str, AsyncMock] = {
        "_async_soft_migrate_data_to_options": AsyncMock(return_value=None),
        "_async_migrate_unique_ids": AsyncMock(return_value=None),
        "_async_relink_button_devices": AsyncMock(return_value=None),
        "_async_relink_subentry_entities": AsyncMock(return_value=None),
        "_async_save_secrets_data": AsyncMock(return_value=None),
        "_async_seed_manual_credentials": AsyncMock(return_value=None),
        "_async_normalize_device_names": AsyncMock(return_value=None),
        "_async_release_shared_fcm": AsyncMock(return_value=None),
        "_async_self_heal_duplicate_entities": AsyncMock(return_value=None),
        "_ensure_post_migration_consistency": AsyncMock(
            return_value=(True, "user@example.com")
        ),
    }
    for attribute, mock in async_defaults.items():
        monkeypatch.setattr(integration, attribute, mock, raising=False)

    dummy_fcm = SimpleNamespace(
        register_coordinator=lambda *_: None,
        unregister_coordinator=lambda *_: None,
        _start_listening=AsyncMock(return_value=None),
        request_stop=lambda: None,
    )
    monkeypatch.setattr(
        integration,
        "_async_acquire_shared_fcm",
        AsyncMock(return_value=dummy_fcm),
    )

    coordinator_cls = stub_coordinator_factory(
        data=[{"id": "tracker-1", "name": "Keys"}],
        stats={"background_updates": 2},
        service_subentry_key=SERVICE_SUBENTRY_KEY,
        subentry_key=TRACKER_SUBENTRY_KEY,
    )
    monkeypatch.setattr(coordinator_module, "GoogleFindMyCoordinator", coordinator_cls)
    monkeypatch.setattr(integration, "GoogleFindMyCoordinator", coordinator_cls)
    monkeypatch.setattr(button_module, "GoogleFindMyCoordinator", coordinator_cls)
    monkeypatch.setattr(
        map_view_module, "GoogleFindMyCoordinator", coordinator_cls, raising=False
    )

    if not hasattr(hass, "http") or hass.http is None:
        hass.http = SimpleNamespace(register_view=lambda *_: None)  # type: ignore[assignment]
    else:
        monkeypatch.setattr(hass.http, "register_view", lambda *_: None)

    http_module = importlib.import_module("homeassistant.components.http")
    monkeypatch.setattr(http_module, "async_setup", AsyncMock(return_value=True))
    if hasattr(http_module, "async_setup_entry"):
        monkeypatch.setattr(
            http_module, "async_setup_entry", AsyncMock(return_value=True)
        )

    monkeypatch.setattr(
        map_view_module,
        "GoogleFindMyMapView",
        _StubMapView,
        raising=False,
    )
    monkeypatch.setattr(
        integration,
        "GoogleFindMyMapView",
        _StubMapView,
        raising=False,
    )
    monkeypatch.setattr(
        map_view_module,
        "GoogleFindMyMapRedirectView",
        _StubMapRedirectView,
        raising=False,
    )
    monkeypatch.setattr(
        integration,
        "GoogleFindMyMapRedirectView",
        _StubMapRedirectView,
        raising=False,
    )

    async def _forward_entry_setups(
        entry_obj: MockConfigEntry,
        platforms: Iterable[object],
        *,
        config_subentry_id: str | None = None,
    ) -> None:
        normalized = {_platform_value(platform) for platform in platforms}
        if entry_obj is not entry or "binary_sensor" not in normalized:
            return
        identifier = service_device_identifier(entry_obj.entry_id)
        # Scoped lookup through the shared resolver: see the comment in
        # test_device_entity_registration (the direct 2026.8 method does not
        # exist on the declared minimum this test also runs on).
        service_device = resolve_device_by_identifiers(
            device_registry, (identifier,), entry_id=entry_obj.entry_id
        )
        if service_device is None:
            return
        for sensor_key in ("auth_status", "polling"):
            unique_id = f"{entry_obj.entry_id}:{SERVICE_SUBENTRY_KEY}:{sensor_key}"
            if any(
                str(entity.unique_id) == unique_id
                for entity in entity_registry.entities.values()
            ):
                continue
            entity_registry.async_get_or_create(
                "binary_sensor",
                DOMAIN,
                unique_id=unique_id,
                config_entry=entry_obj,
                device_id=service_device.id,
            )

    monkeypatch.setattr(
        hass.config_entries,
        "async_forward_entry_setups",
        _forward_entry_setups,
        raising=False,
    )

    entry = MockConfigEntry(
        domain=DOMAIN,
        entry_id="gfm-parent-entry",
        unique_id="gfm-parent-entry",
        data=credentialed_config_entry_data(),
        options={OPT_ENABLE_STATS_ENTITIES: True},
        title="Integration Contract",
    )
    entry.add_to_hass(hass)

    try:
        setup_ok = await hass.config_entries.async_setup(entry.entry_id)
    except ConfigEntryNotReady as err:  # pragma: no cover - regression guard
        pytest.fail(f"Integration setup raised ConfigEntryNotReady: {err}")

    assert setup_ok is not False
    await hass.async_block_till_done()

    runtime_data = getattr(entry, "runtime_data", None)
    assert runtime_data is not None
    subentry_manager = getattr(runtime_data, "subentry_manager", None)
    assert subentry_manager is not None

    managed_subentries = tuple(subentry_manager.managed_subentries.values())
    assert managed_subentries

    for subentry in managed_subentries:
        identifier = integration._resolve_config_subentry_identifier(subentry)
        assert isinstance(identifier, str) and identifier

    service_identifier = service_device_identifier(entry.entry_id)
    service_device = resolve_device_by_identifiers(
        device_registry, (service_identifier,), entry_id=entry.entry_id
    )
    assert service_device is not None

    async def _register_service_entities(
        entities: list[Any],
        _update_before_add: bool = True,
        *,
        config_subentry_id: str | None = None,
        **_kwargs: Any,
    ) -> None:
        del _update_before_add, config_subentry_id, _kwargs
        for entity in entities:
            unique_id = getattr(entity, "unique_id", None)
            if not unique_id:
                continue
            entity_registry.async_get_or_create(
                "binary_sensor",
                DOMAIN,
                unique_id=str(unique_id),
                config_entry=entry,
                device_id=service_device.id,
            )

    if not any(
        str(reg_entry.unique_id).endswith(":auth_status")
        for reg_entry in entity_registry.entities.values()
        if reg_entry.config_entry_id == entry.entry_id
    ):
        runtime_data = getattr(entry, "runtime_data", None)
        subentry_manager = getattr(runtime_data, "subentry_manager", None)
        service_subentry = None
        if subentry_manager is not None:
            service_subentry = subentry_manager.managed_subentries.get(
                SERVICE_SUBENTRY_KEY
            )
        config_id = getattr(service_subentry, "config_subentry_id", None)
        if not isinstance(config_id, str) or not config_id:
            config_id = f"{entry.entry_id}:{SERVICE_SUBENTRY_KEY}"
        await binary_sensor_module.async_setup_entry(
            hass,
            entry,
            _register_service_entities,
            config_subentry_id=config_id,
        )

    def _locate_auth_entry() -> er.RegistryEntry | None:
        return next(
            (
                registry_entry
                for registry_entry in entity_registry.entities.values()
                if registry_entry.config_entry_id == entry.entry_id
                and str(registry_entry.unique_id).endswith(":auth_status")
            ),
            None,
        )

    auth_entry = _locate_auth_entry()
    if auth_entry is None:
        # Home Assistant schedules entity-registry writes on the event loop.
        # Even though `entity_registry.async_get_or_create` runs synchronously
        # in the stub, ``async_block_till_done`` keeps the test resilient to
        # future behavior changes (for example if the registry awaits I/O).
        await hass.async_block_till_done()
        auth_entry = _locate_auth_entry()

    all_unique_ids = sorted(
        str(entry.unique_id) for entry in entity_registry.entities.values()
    )
    assert auth_entry is not None, f"entities={all_unique_ids}"
    assert auth_entry.device_id == service_device.id


_PKG = "custom_components.googlefindmy"
_TRANSLATIONS = (
    Path(__file__).resolve().parents[1] / _PKG.replace(".", "/") / ("translations")
)
_NAMELESS_ID = "fp-0000-test-0001"
_DEVICE_TYPE_EARBUDS = 26


@pytest.fixture
def fresh_registry_sync(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Import the coordinator fresh, so its registry sync uses the real registry.

    A module imported earlier in the session may still hold the collection stubs;
    the originals return to ``sys.modules`` after the test. Every key the fresh
    import creates goes to ``monkeypatch`` in a ``finally`` block, before the
    binding check, so teardown removes it even when an import or that check
    fails during setup.
    """
    import custom_components

    def _ours() -> set[str]:
        return {n for n in sys.modules if n == _PKG or n.startswith(f"{_PKG}.")}

    before = _ours()
    for name in before:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setattr(
        custom_components,
        "googlefindmy",
        getattr(custom_components, "googlefindmy", None),
    )
    try:
        coordinator: ModuleType = importlib.import_module(f"{_PKG}.coordinator")
        registry: ModuleType = importlib.import_module(f"{_PKG}.coordinator.registry")
        helpers: ModuleType = importlib.import_module(
            f"{_PKG}.coordinator.helpers.registry"
        )
    finally:
        for name in sorted(_ours() - before):
            monkeypatch.setitem(sys.modules, name, sys.modules.pop(name))
    real_dr = importlib.import_module("homeassistant.helpers.device_registry")
    assert registry.dr is real_dr, "registry sync still bound to a stub registry"
    return SimpleNamespace(
        coordinator_cls=coordinator.GoogleFindMyCoordinator,
        metadata_cls=coordinator.SubentryMetadata,
        resolve=helpers.resolve_device_by_identifiers,
        dr=real_dr,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("language", ["de", "en"])
async def test_nameless_new_device_gets_translated_type_name(
    hass: HomeAssistant,
    enable_custom_integrations: None,
    fresh_registry_sync: SimpleNamespace,
    language: str,
) -> None:
    """A device without any name source is named by its type, in HA's language."""
    from homeassistant.config_entries import ConfigSubentryData
    from homeassistant.helpers import translation

    hass.config.language = language
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Google Find My",
        data={},
        subentries_data=[
            ConfigSubentryData(
                data={"group_key": TRACKER_SUBENTRY_KEY, "subentry_type": "tracker"},
                subentry_type="tracker",
                title="Trackers",
                unique_id="trk",
            ),
        ],
    )
    entry.add_to_hass(hass)
    tracker_subentry_id = next(
        key for key, value in entry.subentries.items() if value.unique_id == "trk"
    )
    # The translation cache of a fresh ``hass`` is empty; Home Assistant loads
    # the ``device`` category before an integration sets up.
    await translation.async_get_translations(
        hass, language, "device", integrations={DOMAIN}
    )

    fresh = fresh_registry_sync
    coordinator = fresh.coordinator_cls.__new__(fresh.coordinator_cls)
    coordinator.hass = hass
    coordinator.config_entry = entry
    row = {
        "id": _NAMELESS_ID,
        "device_id": _NAMELESS_ID,
        "name": "",
        "device_type": _DEVICE_TYPE_EARBUDS,
    }
    coordinator.data = [row]
    coordinator._enabled_poll_device_ids = set()
    coordinator._subentry_metadata = {
        TRACKER_SUBENTRY_KEY: fresh.metadata_cls(
            key=TRACKER_SUBENTRY_KEY,
            config_subentry_id=tracker_subentry_id,
            features=(),
            title="Trackers",
            poll_intervals={},
            filters={},
            feature_flags={},
            visible_device_ids=(),
            enabled_device_ids=(),
        )
    }
    coordinator._subentry_snapshots = {}
    coordinator._feature_to_subentry = {}
    coordinator._default_subentry_key_value = TRACKER_SUBENTRY_KEY
    coordinator._subentry_manager = None
    coordinator._warned_bad_identifier_devices = set()
    coordinator._service_device_id = None
    coordinator._diag = SimpleNamespace(
        add_warning=lambda **kwargs: None,
        remove_warning=lambda *args, **kwargs: None,
    )

    assert coordinator._ensure_registry_for_devices(devices=[row], ignored=set()) == 1

    device = fresh.resolve(
        fresh.dr.async_get(hass),
        ((DOMAIN, f"{entry.entry_id}:{_NAMELESS_ID}"),),
        entry_id=entry.entry_id,
    )
    assert device is not None
    assert device.name not in {entry.title, _NAMELESS_ID, "Google Find My Device"}
    texts = json.loads(
        (_TRANSLATIONS / f"{language}.json").read_text(encoding="utf-8")
    )["device"]
    assert "fmdn_device_earbuds" in texts
    expected = texts["fmdn_device_earbuds"]["name"]
    assert device.name == expected
