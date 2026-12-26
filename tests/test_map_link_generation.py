# tests/test_map_link_generation.py
"""Revoking all public links of an account: the button, the Map View switch, setup.

A link counts as revoked when ``resolve_public_access`` no longer knows its token. Saving anything that is not a revocation must leave the links alone.
"""

from __future__ import annotations

import hmac
import importlib
from dataclasses import asdict
from types import SimpleNamespace
from typing import Any

import pytest
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import device_registry as dr

import custom_components.googlefindmy as integration
from custom_components.googlefindmy import config_flow, const, map_access, map_links
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.map_access import (
    LINK_GENERATION,
    MAP_SECRET,
    arm_map_links,
    install_map_links,
    install_map_secret,
    link_token,
    make_link,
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


def _opens(hass: Any, token: str) -> bool:
    return map_access.resolve_public_access(hass, token) is not None


class _Disk:
    """What the double of the link store reads and writes."""

    def __init__(self) -> None:
        self.links: list[map_links.MapLink] = []
        self.saved: Any = None
        self.broken = False


@pytest.fixture
def no_disk(monkeypatch: pytest.MonkeyPatch) -> _Disk:
    """Replace the link store; ``test_map_links_store.py`` covers the real one."""

    disk = _Disk()

    class _Store:
        async def async_load(self) -> Any:
            if disk.saved is None and disk.links:
                return {
                    "secret_id": hmac.new(
                        MAP_SECRET, b"map_links store", "sha256"
                    ).hexdigest(),
                    "links": [asdict(link) for link in disk.links],
                }
            return disk.saved

        async def async_save(self, data: Any) -> None:
            if not disk.broken:
                disk.saved = data

    monkeypatch.setattr(map_links, "_store", lambda _hass: _Store())
    return disk


# ---------------------------------- setup ----------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options",
    [
        {KEY: LINK_GENERATION, "map_view_token_expiration": False},
        {KEY: LINK_GENERATION, ENABLED: True},
        {KEY: LINK_GENERATION},
        {},
    ],
)
async def test_setup_neither_revokes_nor_draws_a_generation(
    options: dict[str, Any], no_disk: Any
) -> None:
    """An update changes no setting, and older links go on working."""

    entry = make_config_entry(entry_id="entry-1", options=dict(options))
    hass = _hass(entry)
    link = make_link()
    no_disk.links = [link]

    await map_access.async_prepare_public_links(hass, entry)

    assert entry.options == options
    assert hass.config_entries.updates == 0
    assert _opens(hass, share_token(hass, entry)) is (KEY in options)
    assert map_access.has_older_links(entry) is (KEY in options)
    assert _opens(hass, link_token(link.link_id))


@pytest.mark.asyncio
async def test_setup_revokes_everything_while_map_view_is_off(no_disk: Any) -> None:
    """The dialogs do it as well; a version before them kept the generation."""

    entry = make_config_entry(
        entry_id="entry-1",
        options={ENABLED: False, KEY: LINK_GENERATION},
        data={KEY: LINK_GENERATION, "other": 1},
    )
    hass = _hass(entry)
    no_disk.links = [make_link(), make_link("b" * 32, entry_id="entry-2")]
    hass.config_entries.entries.append(make_config_entry(entry_id="entry-2"))

    await map_access.async_prepare_public_links(hass, entry)

    assert entry.options == {ENABLED: False}
    assert entry.data == {"other": 1}
    assert [link.entry_id for link in map_links.active_links(hass)] == ["entry-2"]
    assert [link["entry_id"] for link in no_disk.saved["links"]] == ["entry-2"]


@pytest.mark.asyncio
async def test_without_a_secret_the_links_are_not_loaded(no_disk: Any) -> None:
    entry = make_config_entry(entry_id="entry-1")
    hass = _hass(entry)
    install_map_secret(hass, None)
    await map_access.async_prepare_public_links(hass, entry)
    assert map_links.links_available(hass) is False
    # A later setup makes up for it.
    install_map_secret(hass)
    await map_access.async_prepare_public_links(hass, entry)
    assert map_links.links_available(hass) is True


def test_a_missing_expiry_setting_means_no_expiry() -> None:
    """Not a default to improve: older links were passed on as permanent."""

    entry = make_config_entry(entry_id="entry-1", options={KEY: LINK_GENERATION})
    assert map_access.older_links_expire(entry) is False
    assert _opens(_hass(entry), share_token(_hass(entry), entry))
    entry.options = {**entry.options, "map_view_token_expiration": True}
    assert map_access.older_links_expire(entry) is True


def test_setup_loads_the_links_after_the_secret_and_before_the_devices() -> None:
    source = importlib.import_module("inspect").getsource(integration.async_setup_entry)
    load = source.index("map_access.async_load_map_secret(hass)")
    prepare = source.index("map_access.async_prepare_public_links(hass, entry)")
    assert load < prepare < source.index("async_forward_entry_setups")


# ---------------------------------- flows ----------------------------------


async def _save(entry: Any, user_input: dict[str, Any]) -> None:
    result = await (await _build_flow(entry)).async_step_settings(user_input)
    assert result["type"] == "create_entry"
    entry.options = dict(result["data"])


@pytest.mark.asyncio
@pytest.mark.parametrize("broken", [False, True], ids=["saved", "write-fails"])
async def test_switching_map_view_off_and_on_revokes_every_link(
    no_disk: _Disk, broken: bool
) -> None:
    """Also without a setup in between, and if the link store cannot be written."""

    entry = _EntryStub()
    entry.options = {ENABLED: True, KEY: LINK_GENERATION}
    entry.data = {**entry.data, KEY: LINK_GENERATION}
    link = make_link(entry_id=entry.entry_id)
    no_disk.broken = broken
    flow = await _build_flow(entry)
    install_map_links(flow.hass, link)

    result = await flow.async_step_settings({ENABLED: False})
    assert result["data"][ENABLED] is False
    assert KEY not in result["data"]
    assert map_links.active_links(flow.hass) == []
    assert [x.link_id for x in map_links.unsaved_links(flow.hass)] == (
        [link.link_id] if broken else []
    )

    entry.options = dict(result["data"])
    await _save(entry, {ENABLED: True})
    assert KEY not in entry.options


@pytest.mark.asyncio
async def test_switching_map_view_on_drops_a_generation_that_was_kept() -> None:
    """Version 1.15.55 kept it while Map View was off, and drew a new one here."""

    entry = _EntryStub()
    entry.options = {ENABLED: False, KEY: LINK_GENERATION}
    await _save(entry, {ENABLED: True})
    assert KEY not in entry.options


@pytest.mark.asyncio
@pytest.mark.parametrize("older", [True, False])
async def test_the_expiry_of_older_links_is_offered_only_if_there_are_any(
    older: bool,
) -> None:
    entry = _EntryStub()
    entry.options = {KEY: LINK_GENERATION} if older else {}
    form = await (await _build_flow(entry)).async_step_settings()
    shown = {str(marker) for marker in form["data_schema"].schema}
    assert ("map_view_token_expiration" in shown) is older


@pytest.mark.asyncio
async def test_saving_the_form_without_the_expiry_field_keeps_its_value() -> None:
    entry = _EntryStub()
    entry.options = {"map_view_token_expiration": True}
    await _save(entry, {ENABLED: True})
    assert entry.options["map_view_token_expiration"] is True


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
    [(False, True, True), (True, True, False), (True, False, True)],
)
async def test_reconfigure_follows_the_same_rule(
    monkeypatch: pytest.MonkeyPatch,
    no_disk: _Disk,
    before: bool,
    after: bool,
    revoked: bool,
) -> None:
    """The reconfigure form carries the switch as well, but not the expiry."""

    email = "user@example.com"
    entry = make_config_entry(
        entry_id="entry-reconfigure",
        unique_id=email,
        data={
            const.CONF_GOOGLE_EMAIL: email,
            const.CONF_OAUTH_TOKEN: "token",
            const.DATA_AUTH_METHOD: config_flow._AUTH_METHOD_INDIVIDUAL,
            KEY: LINK_GENERATION,
        },
        options={
            ENABLED: before,
            KEY: LINK_GENERATION,
            "map_view_token_expiration": True,
        },
    )
    flow = config_flow.ConfigFlow()
    flow.hass = _hass(entry)
    install_map_links(flow.hass, make_link(entry_id=entry.entry_id))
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
    assert (KEY not in entry.options) is revoked
    assert (KEY not in entry.data) is revoked
    assert (map_links.active_links(flow.hass) == []) is revoked
    assert entry.options["map_view_token_expiration"] is True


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
    no_disk: _Disk,
) -> None:
    entry = make_config_entry(entry_id="entry-1")
    other = make_config_entry(entry_id="entry-2")
    hass = _hass(entry, other)
    arm_map_links(hass)
    links = make_link(), make_link("b" * 32, entry_id="entry-2")
    install_map_links(hass, *links)
    revoked = share_token(hass, entry), link_token("a" * 32)
    kept = share_token(hass, other), link_token("b" * 32)
    assert all(_opens(hass, token) for token in (*revoked, *kept))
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

    assert not any(_opens(hass, token) for token in revoked)
    assert all(_opens(hass, token) for token in kept)
    assert KEY not in entry.options
    assert device.configuration_url == map_access.device_page_url("entry-1", "device-a")


@pytest.mark.asyncio
async def test_the_button_reports_a_failed_write_and_repeats_it(no_disk: _Disk) -> None:
    entry = make_config_entry(entry_id="entry-1")
    hass = _hass(entry)
    install_map_links(hass, make_link())
    no_disk.broken = True

    with pytest.raises(HomeAssistantError) as raised:
        await _button(hass, entry).async_press()

    assert raised.value.translation_key == "map_links_not_saved"
    assert not _opens(hass, link_token("a" * 32))
    no_disk.broken = False
    await _button(hass, entry).async_press()
    assert no_disk.saved["links"] == []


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
