# tests/test_map_link_generation.py
"""Revoking map links: the button, the Map View switch, and setup.

A link counts as revoked when ``resolve_entry_by_token`` no longer knows its
token. Saving anything that is not a revocation must leave the links alone.
"""

from __future__ import annotations

import importlib
from types import SimpleNamespace
from typing import Any

import pytest
from homeassistant.helpers import device_registry as dr

import custom_components.googlefindmy as integration
from custom_components.googlefindmy import config_flow, const, map_access
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.map_access import (
    LINK_GENERATION,
    arm_map_links,
    expected_token,
    install_map_secret,
    share_token,
)
from tests.test_options_flow_subentries import _build_flow, _EntryStub

KEY = "map_link_generation"
ENABLED = "map_view_enabled"
_BASE = "https://ha.example"


class _Entries:
    """Config entry manager double that applies updates like the core."""

    def __init__(self, *entries: Any) -> None:
        self.entries = list(entries)
        self.updates = 0

    def async_entries(self, domain: str | None = None) -> list[Any]:
        return list(self.entries) if domain in (None, const.DOMAIN) else []

    def async_get_entry(self, entry_id: str) -> Any:
        return next((e for e in self.entries if e.entry_id == entry_id), None)

    def async_update_entry(self, entry: Any, **changes: Any) -> bool:
        self.updates += 1
        for name, value in changes.items():
            setattr(entry, name, value)
        return True


def _hass(*entries: Any) -> Any:
    hass = SimpleNamespace(
        data={"core.uuid": "test-ha"}, config_entries=_Entries(*entries)
    )
    install_map_secret(hass)
    return hass


# ---------------------------------- setup ----------------------------------


def test_setup_draws_one_generation_and_keeps_it() -> None:
    """Every restart runs this; a second value would revoke all links."""

    entry = make_config_entry(options={"other": 1})
    hass = _hass(entry)

    map_access.async_ensure_map_link_generation(hass, entry)
    first = entry.options[KEY]
    map_access.async_ensure_map_link_generation(hass, entry)

    assert len(first) == 32 and int(first, 16) >= 0
    assert entry.options == {"other": 1, KEY: first}
    assert hass.config_entries.updates == 1


@pytest.mark.parametrize("broken", [None, "", "x" * 32, 5])
def test_setup_replaces_an_unusable_generation(broken: Any) -> None:
    entry = make_config_entry(options={KEY: broken})
    map_access.async_ensure_map_link_generation(_hass(entry), entry)
    assert len(entry.options[KEY]) == 32
    assert entry.options[KEY] != broken


def test_setup_draws_nothing_while_map_view_is_off() -> None:
    entry = make_config_entry(options={ENABLED: False})
    hass = _hass(entry)
    map_access.async_ensure_map_link_generation(hass, entry)
    assert hass.config_entries.updates == 0


def test_setup_prepares_the_links_before_it_creates_the_devices() -> None:
    """``device_info`` clears the link when there is no token yet."""

    source = importlib.import_module("inspect").getsource(integration.async_setup_entry)
    load = source.index("map_access.async_load_map_secret(hass)")
    ensure = source.index("map_access.async_ensure_map_link_generation(hass, entry)")
    assert load < ensure < source.index("async_forward_entry_setups")


# ---------------------------------- flows ----------------------------------


async def _save(entry: Any, user_input: dict[str, Any]) -> None:
    result = await (await _build_flow(entry)).async_step_settings(user_input)
    assert result["type"] == "create_entry"
    entry.options = dict(result["data"])


@pytest.mark.asyncio
async def test_switching_map_view_off_and_on_revokes_the_old_links() -> None:
    entry = _EntryStub()
    entry.options = {ENABLED: True, KEY: LINK_GENERATION}

    await _save(entry, {ENABLED: False})
    assert entry.options[KEY] == LINK_GENERATION
    await _save(entry, {ENABLED: True})

    assert len(entry.options[KEY]) == 32
    assert entry.options[KEY] != LINK_GENERATION


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", [{ENABLED: True}, {}], ids=["on", "key-missing"])
async def test_saving_another_setting_revokes_nothing(stored: dict[str, Any]) -> None:
    """A missing switch means on, so saving it for the first time is no change."""

    entry = _EntryStub()
    entry.options = {**stored, KEY: LINK_GENERATION}

    await _save(entry, {ENABLED: True, "show_location_age": True})

    assert entry.options[ENABLED] is True
    assert entry.options[KEY] == LINK_GENERATION


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("before", "after", "revoked"),
    [(False, True, True), (True, True, False), (True, False, False)],
)
async def test_reconfigure_follows_the_same_rule(
    monkeypatch: pytest.MonkeyPatch, before: bool, after: bool, revoked: bool
) -> None:
    """The reconfigure form carries the switch as well."""

    email = "user@example.com"
    entry = make_config_entry(
        entry_id="entry-reconfigure",
        unique_id=email,
        data={
            const.CONF_GOOGLE_EMAIL: email,
            const.CONF_OAUTH_TOKEN: "token",
            const.DATA_AUTH_METHOD: config_flow._AUTH_METHOD_INDIVIDUAL,
        },
        options={ENABLED: before, KEY: LINK_GENERATION},
    )
    flow = config_flow.ConfigFlow()
    flow.hass = _hass(entry)
    flow.context = {
        "entry_id": entry.entry_id,
        "is_reconfigure": True,
        "reconfigure_options": dict(entry.options),
    }
    flow._auth_data = dict(entry.data)
    flow._available_devices = [("Keys", "device-1")]

    async def _nothing(*_args: Any, **_kwargs: Any) -> None:
        return None

    for name in (
        "_async_prepare_account_context",
        "_async_trigger_core_subentry_repair",
        "_async_sync_feature_subentries",
        "_async_cleanup_stale_subentries",
        "_async_reload_entry_after_reconfigure",
    ):
        monkeypatch.setattr(flow, name, _nothing)
    monkeypatch.setattr(flow, "_reset_reconfigure_subentry_context", lambda _entry: {})

    result = await flow.async_step_device_selection({ENABLED: after})

    assert result["reason"] == "reconfigure_successful"
    assert entry.options[ENABLED] is after
    assert (entry.options[KEY] != LINK_GENERATION) is revoked
    assert len(entry.options[KEY]) == 32


# --------------------------------- button ----------------------------------


def _button(hass: Any, entry: Any) -> Any:
    module = importlib.import_module("custom_components.googlefindmy.button")
    button = module.GoogleFindMyRenewMapLinksButton(
        SimpleNamespace(hass=hass, config_entry=entry),
        subentry_key=const.SERVICE_SUBENTRY_KEY,
        subentry_identifier="service-subentry",
    )
    button.hass = hass
    button._context = None
    return button


def test_the_button_sits_on_the_service_device_of_its_account() -> None:
    entry = make_config_entry(entry_id="entry-1")
    button = _button(_hass(entry), entry)
    assert button.unique_id == "googlefindmy_entry-1_service-subentry_renew_map_links"
    service_device = const.service_device_identifier("entry-1")
    assert service_device in button.device_info.identifiers


@pytest.mark.asyncio
async def test_the_button_revokes_the_links_and_leaves_the_devices_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entry = make_config_entry(entry_id="entry-1")
    other = make_config_entry(entry_id="entry-2")
    hass = _hass(entry, other)
    arm_map_links(hass)
    old, kept = share_token(hass, entry), share_token(hass, other)
    registry = dr.async_get(hass)
    device = registry.async_get_or_create(
        config_entry_id="entry-1",
        identifiers={(const.DOMAIN, "entry-1:device-a")},
        manufacturer="Google",
        model="Tag",
        name="A",
        configuration_url=map_access.device_page_url("entry-1", "device-a"),
    )
    button = _button(hass, entry)
    assert button.available is True

    await button.async_press()

    seed = const.map_token_secret_seed("test-ha", "entry-1", False)
    new = expected_token(seed, entry.options[KEY])
    assert new != old
    assert map_access.resolve_entry_by_token(hass, old) is None
    assert map_access.resolve_entry_by_token(hass, kept) is other
    assert device.configuration_url == map_access.device_page_url("entry-1", "device-a")


@pytest.mark.asyncio
async def test_the_button_does_nothing_while_map_view_is_off() -> None:
    entry = make_config_entry(options={ENABLED: False, KEY: LINK_GENERATION})
    hass = _hass(entry)
    button = _button(hass, entry)
    assert button.available is False
    await button.async_press()
    assert hass.config_entries.updates == 0


def test_the_button_is_unavailable_without_an_entry() -> None:
    assert _button(_hass(), None).available is False


# ------------------------------ device links -------------------------------


@pytest.mark.asyncio
async def test_the_refresh_replaces_a_tokenized_link_even_without_a_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every signed-in user can read the registry, so no token may stay there."""

    entry = make_config_entry(entry_id="entry-1")
    hass = _hass(entry)
    install_map_secret(hass, None)
    registry = dr.async_get(hass)
    device = registry.async_get_or_create(
        config_entry_id="entry-1",
        identifiers={(const.DOMAIN, "entry-1:device-a")},
        manufacturer="Google",
        model="Tag",
        name="A",
        configuration_url=f"{_BASE}/api/googlefindmy/map/device-a?token=old",
    )

    await integration._async_refresh_device_urls(hass)

    assert (
        device.configuration_url == "homeassistant://googlefindmy-map/entry-1/device-a"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("url", "cleared"),
    [
        (f"{_BASE}/api/googlefindmy/map/device-a?token=old", True),
        ("homeassistant://googlefindmy-map/entry-1/device-a", True),
        ("homeassistant://config/devices", False),
        ("https://vendor.example/device", False),
        (None, False),
    ],
)
async def test_the_foreign_half_of_a_split_device_loses_only_our_link(
    monkeypatch: pytest.MonkeyPatch, url: str | None, cleared: bool
) -> None:
    """Core 2026.8 left a copy of our link on the other integration's device."""

    hass = _hass(make_config_entry(entry_id="entry-1"))
    registry = dr.async_get(hass)
    device = registry.async_get_or_create(
        config_entry_id="foreign-entry",
        identifiers={(const.DOMAIN, "entry-1:device-a"), ("bermuda", "aa:bb")},
        manufacturer="Google",
        model="Tag",
        name="A",
        configuration_url=url,
    )
    writes = len(registry.updated)

    await integration._async_refresh_device_urls(hass)

    # The registry stub records a ``None`` but does not apply it.
    written = registry.updated[writes:]
    assert [w["configuration_url"] for w in written] == ([None] if cleared else [])
    assert all(w["device_id"] == device.id for w in written)


@pytest.mark.asyncio
async def test_the_refresh_leaves_the_device_of_the_account_alone() -> None:
    """The service device is no tracker, also if its other marks are missing."""

    hass = _hass(make_config_entry(entry_id="entry-1"))
    registry = dr.async_get(hass)
    registry.async_get_or_create(
        config_entry_id="entry-1",
        identifiers={(const.DOMAIN, f"{const.SERVICE_DEVICE_IDENTIFIER_PREFIX}x")},
        manufacturer="Google",
        model="Service",
        name="Service",
        configuration_url="https://docs.example/",
    )
    writes = len(registry.updated)

    await integration._async_refresh_device_urls(hass)

    assert len(registry.updated) == writes


def test_the_link_of_an_entity_needs_neither_hass_nor_a_token() -> None:
    from custom_components.googlefindmy.entity import (  # noqa: PLC0415
        GoogleFindMyDeviceEntity,
    )

    entity = GoogleFindMyDeviceEntity.__new__(GoogleFindMyDeviceEntity)
    entry = make_config_entry(entry_id="entry-1")
    entity.hass = None
    entity.coordinator = SimpleNamespace(config_entry=entry)
    entity._device = {"id": "device/a?", "name": "A"}

    assert entity.device_configuration_url() == (
        "homeassistant://googlefindmy-map/entry-1/device%2Fa%3F"
    )
    entity.coordinator = SimpleNamespace(config_entry=None)
    assert entity.device_configuration_url() is None
