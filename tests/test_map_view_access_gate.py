# tests/test_map_view_access_gate.py
"""Who sees the map with a Home Assistant sign-in, and how far back a link shows.

The tests send real requests through the HTTP server and the authentication of
Home Assistant, because the decision rests on what those leave on a request. The
share token itself is covered by ``test_map_view_token_gate.py``.
"""

from __future__ import annotations

import re
import sys
import time
from collections.abc import Awaitable, Callable, Iterator
from datetime import datetime, timedelta
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from tests.helpers.map_access import (
    LINK_GENERATION,
    MAP_SECRET,
    FakeMapRequest,
    link_token,
    share_token,
)

try:
    from tests.helpers.ha_plugin import MockConfigEntry
except ImportError:  # pragma: no cover - optional test dependency
    pytest.skip(
        "a Home Assistant pytest plugin is required for the map access tests",
        allow_module_level=True,
    )

_PKG = "custom_components.googlefindmy"
_DOMAIN = "googlefindmy"
_DEVICE = "device-a"
_TRACKER = "device_tracker.tag_a"
_NONCE = "X-GoogleFindMy-Map-Nonce"


@pytest.fixture(autouse=True)
def _real_modules(use_real_homeassistant_modules: None) -> None:
    """Run every test in this module against the real Home Assistant modules."""


@pytest.fixture
def gfmy(monkeypatch: pytest.MonkeyPatch) -> Iterator[ModuleType]:
    """Import the integration fresh so it binds to the real Home Assistant."""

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
        import custom_components.googlefindmy as mod

        yield mod
    finally:
        for name in sorted(_ours() - before):
            monkeypatch.setitem(sys.modules, name, sys.modules.pop(name))


class _World:
    """One entry with a tracker, and the three map views on a real server."""

    def __init__(self, hass: Any, map_view: ModuleType, map_access: ModuleType) -> None:
        self.hass, self.map_view, self.map_access = hass, map_view, map_access
        self.entry = self.add_entry("entry-1")
        self.add_tracker(self.entry, _DEVICE, "tag_a")
        hass.data["core.uuid"] = "test-instance"
        hass.data.setdefault(_DOMAIN, {})["map_access"] = map_access.MapAccessState(
            secret=MAP_SECRET
        )
        hass.http.register_view(map_view.GoogleFindMyMapView(hass))
        hass.http.register_view(map_view.GoogleFindMyMapRedirectView(hass))
        hass.http.register_view(map_view.GoogleFindMyMapTilesTokenView(hass))

    def add_entry(self, entry_id: str, domain: str = _DOMAIN, **options: Any) -> Any:
        entry = MockConfigEntry(
            domain=domain,
            entry_id=entry_id,
            options={"map_link_generation": LINK_GENERATION, **options},
        )
        entry.add_to_hass(self.hass)
        return entry

    def add_tracker(self, entry: Any, device_id: str, object_id: str) -> None:
        from homeassistant.helpers import device_registry as dr
        from homeassistant.helpers import entity_registry as er

        device = dr.async_get(self.hass).async_get_or_create(
            config_entry_id=entry.entry_id,
            identifiers={(_DOMAIN, f"{entry.entry_id}:{device_id}")},
            name=f"Name of {device_id}",
        )
        er.async_get(self.hass).async_get_or_create(
            "device_tracker",
            _DOMAIN,
            f"{entry.entry_id}:tracker:{device_id}",
            suggested_object_id=object_id,
            config_entry=entry,
            device_id=device.id,
        )

    def set_options(self, **options: Any) -> None:
        self.hass.config_entries.async_update_entry(
            self.entry, options={**self.entry.options, **options}
        )

    @property
    def token(self) -> str:
        """Return the expected token, computed without the module under test."""

        return share_token(self.hass, self.entry)

    def record(self, monkeypatch: pytest.MonkeyPatch, *states: Any) -> list[datetime]:
        """Let the recorder return ``states``; collect the start it is asked for."""

        from homeassistant.components.recorder import history

        starts: list[datetime] = []

        def _states(_hass: Any, start: datetime, *_args: Any) -> dict[str, list[Any]]:
            starts.append(start)
            return {_TRACKER: list(states)}

        monkeypatch.setattr(history, "get_significant_states", _states)
        return starts


@pytest.fixture
async def world(hass: Any, gfmy: ModuleType, monkeypatch: pytest.MonkeyPatch) -> _World:
    from homeassistant.components import http

    # The test client serves the app itself. Newer versions of Home Assistant
    # would bind port 8123 during setup as well (the floor has no such method).
    monkeypatch.setattr(
        http.HomeAssistantHTTP, "async_bind", AsyncMock(), raising=False
    )
    # Not ``async_setup_component``: the loader of the plugin and the freshly
    # imported one keep separate classes and do not recognize each other's.
    assert await http.async_setup(hass, {})
    from custom_components.googlefindmy import map_access, map_view

    return _World(hass, map_view, map_access)


Get = Callable[..., Awaitable[Any]]


@pytest.fixture
async def admin(world: _World, hass_client: Any) -> Get:
    return _getter(await hass_client())


@pytest.fixture
async def nobody(world: _World, hass_client_no_auth: Any) -> Get:
    return _getter(await hass_client_no_auth())


@pytest.fixture
async def reader(
    world: _World, hass_client: Any, hass_read_only_access_token: str
) -> Get:
    return _getter(await hass_client(hass_read_only_access_token))


def _getter(client: Any) -> Get:
    async def _get(device: str = _DEVICE, path: str = "map", **query: str) -> Any:
        return await client.get(
            f"/api/googlefindmy/{path}/{device}", params=query, allow_redirects=False
        )

    return _get


async def _seen(response: Any) -> tuple[int, str, dict[str, str]]:
    headers = {k: v for k, v in response.headers.items() if k != "Date"}
    return response.status, await response.text(), headers


# ------------------------------- Signed in ---------------------------------


@pytest.mark.asyncio
async def test_an_admin_sees_the_map_without_a_token(admin: Get) -> None:
    response = await admin(entry="entry-1")
    assert response.status == 200
    assert "drawMap();" in await response.text()
    assert response.headers["Cache-Control"] == "no-store"


@pytest.mark.asyncio
async def test_a_user_sees_a_device_they_may_read(
    reader: Get, hass_read_only_user: Any
) -> None:
    hass_read_only_user.mock_policy({"entities": {"entity_ids": {_TRACKER: True}}})
    assert (await reader(entry="entry-1")).status == 200


@pytest.mark.asyncio
async def test_the_sign_in_works_while_the_secret_is_unavailable(
    world: _World, admin: Get
) -> None:
    world.hass.data[_DOMAIN]["map_access"].secret = None
    assert (await admin(entry="entry-1")).status == 200


@pytest.mark.asyncio
async def test_every_refusal_of_a_signed_in_user_looks_the_same(
    world: _World, admin: Get, reader: Get, hass_read_only_user: Any
) -> None:
    """The answer does not tell which entries and devices exist."""

    world.add_entry("foreign", domain="other")
    switched_off = world.add_entry("switched-off", map_view_enabled=False)
    world.add_tracker(switched_off, "device-c", "tag_c")
    second = world.add_entry("entry-2")
    world.add_tracker(second, "device-b", "tag_b")
    hass_read_only_user.mock_policy(
        {"entities": {"entity_ids": {"device_tracker.tag_b": True}}}
    )

    expected = await _seen(await admin(entry="unknown"))
    assert expected[0] == 404
    assert "Map not found" in expected[1]
    for response in (
        await admin(entry=""),
        await admin(entry="foreign"),
        await admin("device-c", entry="switched-off"),
        await admin("no-such-device", entry="entry-1"),
        # A device of the other entry, and one the user may not read.
        await admin("device-b", entry="entry-1"),
        await reader(entry="entry-1"),
    ):
        assert await _seen(response) == expected
    assert (await reader("device-b", entry="entry-2")).status == 200


@pytest.mark.asyncio
async def test_the_not_found_page_speaks_the_language_of_home_assistant(
    world: _World, admin: Get
) -> None:
    world.hass.config.language = "de"
    page = await (await admin(entry="unknown")).text()
    assert '<html lang="de">' in page
    assert "Karte nicht gefunden" in page


@pytest.mark.asyncio
async def test_a_signed_url_is_no_sign_in(world: _World, nobody: Get) -> None:
    """``authSig`` authenticates the request, but the address could be passed on."""

    from homeassistant.components.http.auth import async_sign_path

    client = nobody.__closure__[0].cell_contents  # type: ignore[attr-defined]
    path = f"/api/googlefindmy/map/{_DEVICE}?entry=entry-1"
    signed = async_sign_path(world.hass, path, timedelta(minutes=5))
    assert "authSig=" in signed
    assert (await client.get(signed)).status == 401
    # A header that does not authenticate leaves the decision to the signature.
    useless = {"Authorization": "Basic eDp4"}
    assert (await client.get(signed, headers=useless)).status == 401


def test_only_the_header_of_a_user_is_a_sign_in(world: _World) -> None:
    """Home Assistant authenticates other ways too, as for its Supervisor."""

    request = FakeMapRequest(headers={"Authorization": "Bearer x"})
    request["ha_authenticated"] = True
    request["hass_user"] = user = object()
    assert world.map_view._signed_in_user(request) is user
    del request.headers["Authorization"]
    assert world.map_view._signed_in_user(request) is None


@pytest.mark.parametrize(
    ("serial", "expected"), [(None, "device-a"), ("", "device-a"), ("serial", "serial")]
)
def test_the_link_of_a_device_does_not_change(
    world: _World, serial: str | None, expected: str
) -> None:
    """Identifiers are a set; its order must not decide which id the link has."""

    names = ["entry-1:device-a", "entry-1:subentry:device-a", "entry-1:z:device-a"]
    for ordered in (names, names[::-1]):
        device = SimpleNamespace(
            identifiers=[(_DOMAIN, name) for name in ordered], serial_number=serial
        )
        assert world.map_access.map_device_id(device, {"entry-1"}) == expected


@pytest.mark.asyncio
async def test_without_a_sign_in_only_the_token_counts(
    world: _World, nobody: Get
) -> None:
    assert (await nobody(entry="entry-1")).status == 401
    assert (await nobody()).status == 401
    assert (await nobody(token=world.token)).status == 200
    assert (await nobody(entry="entry-1", token=world.token)).status == 200


@pytest.mark.asyncio
async def test_a_part_of_an_entity_name_finds_no_device(
    world: _World, admin: Get, nobody: Get, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A share link is for all devices of the account, but only by their id."""

    from homeassistant.helpers import entity_registry as er

    world.add_tracker(world.entry, f"{_DEVICE}:last_location", "tag_a_last")
    er.async_get(world.hass).async_get_or_create(
        "button",
        _DOMAIN,
        f"entry-1:tracker:{_DEVICE}_play_sound",
        config_entry=world.entry,
    )
    starts = world.record(monkeypatch)

    for guess in ("last_location", "play_sound", "sound"):
        assert (await admin(guess, entry="entry-1")).status == 404
        await nobody(guess, token=world.token)
    assert starts == []
    await nobody(token=world.token)
    assert len(starts) == 1


@pytest.mark.asyncio
async def test_a_sign_in_without_an_entry_still_needs_the_token(
    world: _World, admin: Get
) -> None:
    assert (await admin()).status == 401
    assert (await admin(token=world.token)).status == 200


@pytest.mark.asyncio
async def test_the_other_views_accept_only_the_token(admin: Get) -> None:
    """The panel uses neither; the redirect serves links of earlier versions."""

    assert (await admin(path="redirect_map", entry="entry-1")).status == 401
    client = admin.__closure__[0].cell_contents  # type: ignore[attr-defined]
    response = await client.get("/api/googlefindmy/map_tiles_token?entry=entry-1")
    assert response.status == 401


# -------------------------------- History ----------------------------------


def _state(
    written: datetime,
    seen: datetime | None = None,
    lat: float = 1.5,
    **attributes: Any,
) -> Any:
    attributes |= {"latitude": lat, "longitude": 2.5}
    if seen is not None:
        attributes["last_seen"] = seen.timestamp()
    return SimpleNamespace(state="home", last_updated=written, attributes=attributes)


def _shown(page: str) -> list[float]:
    match = re.search(r"var locations = (\[.*?\]);", page)
    assert match is not None
    return [float(lat) for lat in re.findall(r'"lat": ([\d.]+)', match[1])]


@pytest.mark.asyncio
async def test_a_share_link_shows_at_most_seven_days(
    world: _World, admin: Get, nobody: Get, monkeypatch: pytest.MonkeyPatch
) -> None:
    from homeassistant.util import dt as dt_util

    now = dt_util.utcnow()
    long_ago = now - timedelta(days=20)
    starts = world.record(
        monkeypatch,
        # What the recorder adds as the state at the start of the range.
        _state(long_ago, lat=1.0),
        # A fresh state that repeats an old fix, as after a restart.
        _state(now, seen=long_ago - timedelta(minutes=1), lat=2.0),
        _state(now - timedelta(days=1), lat=3.0),
        # A report that named a place only: new itself, with the old position.
        _state(
            now,
            seen=now - timedelta(hours=1),
            lat=4.0,
            position_seen=long_ago.isoformat(),
        ),
        _state(
            now,
            seen=now - timedelta(hours=2),
            lat=5.0,
            position_seen=(now - timedelta(days=2)).isoformat(),
        ),
    )
    wanted = (now - timedelta(days=30)).isoformat()

    shared = await (await nobody(token=world.token, start=wanted)).text()
    signed_in = await (await admin(entry="entry-1", start=wanted)).text()

    assert _shown(shared) == [3.0, 5.0]
    assert _shown(signed_in) == [2.0, 1.0, 3.0, 5.0, 4.0]
    week = timedelta(days=7)
    assert timedelta(0) <= starts[0] - (now - week) < timedelta(minutes=1)
    assert starts[1].isoformat() == wanted


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["start", "end"])
@pytest.mark.parametrize(
    "value",
    ["0001-01-01T00:00:00Z", "0001-01-01", "9999-12-31T23:59:59Z", "9999-12-31T23:59"],
)
async def test_a_date_without_a_local_time_falls_back_to_the_last_week(
    world: _World, nobody: Get, monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    from homeassistant.util import dt as dt_util

    zone = "America/New_York" if value.startswith("0") else "Asia/Tokyo"
    await world.hass.config.async_set_time_zone(zone)
    starts = world.record(monkeypatch)
    response = await nobody(token=world.token, **{name: value})
    assert response.status == 200
    age = dt_util.utcnow() - starts[0]
    assert timedelta(days=7) <= age < timedelta(days=7, minutes=1)


@pytest.mark.asyncio
async def test_a_share_link_can_show_less_than_seven_days(
    world: _World, nobody: Get, monkeypatch: pytest.MonkeyPatch
) -> None:
    from homeassistant.util import dt as dt_util

    wanted = dt_util.utcnow() - timedelta(days=2)
    # The recorder gives the first state the start of the range as its time; only
    # the report time tells how old it is.
    starts = world.record(
        monkeypatch,
        _state(wanted, lat=1.0),
        _state(wanted, seen=wanted - timedelta(days=1), lat=2.0),
    )
    page = await (await nobody(token=world.token, start=wanted.isoformat())).text()
    assert starts == [wanted]
    assert _shown(page) == [2.0]


# -------------------------------- Embedding ---------------------------------


@pytest.mark.asyncio
async def test_the_panel_gets_a_page_that_asks_by_message(
    world: _World, admin: Get
) -> None:
    world.hass.data["map_tiles"] = ["a" * 64]
    first = await admin(entry="entry-1", embed="1")
    second = await admin(entry="entry-1", embed="1")
    page = await first.text()

    nonce = first.headers[_NONCE]
    assert re.fullmatch(r"[0-9a-f]{32}", nonce)
    assert nonce != second.headers[_NONCE]
    assert f"var GFMY_NONCE = '{nonce}';" in page
    assert "gfmyAskPanel('tile-token')" in page
    assert "gfmyAskPanel('navigate'" in page
    assert '<base target="_blank">' in page
    # Drawn only once the frame has a size.
    assert page.count("drawMap();") == 1
    assert "new ResizeObserver(" in page
    # The frame has no address, no token and no sign-in: a request of its own
    # would be refused.
    assert "window.location" not in page
    assert "/api/googlefindmy/map_tiles_token" not in page
    assert world.token not in page
    assert "__GFMY" not in page
    # Links are the business of the panel; the page knows none.
    assert "gfmy-links" not in page
    assert "/googlefindmy-map/" not in page


@pytest.mark.asyncio
async def test_without_a_tile_proxy_the_panel_fetches_the_tiles(
    world: _World, admin: Get
) -> None:
    """OpenStreetMap refuses the frame, which cannot send a referrer."""

    page = await (await admin(entry="entry-1", embed="1")).text()
    assert "gfmyAskPanel('osm-tile'" in page
    assert "tile.openstreetmap.org" not in page
    assert "openstreetmap.org/copyright" in page
    assert "__GFMY" not in page


@pytest.mark.asyncio
async def test_a_page_outside_the_panel_has_no_bridge(
    world: _World, admin: Get, nobody: Get
) -> None:
    for response in (
        await nobody(token=world.token, embed="1"),
        await admin(entry="entry-1"),
    ):
        page = await response.text()
        assert response.status == 200
        assert _NONCE not in response.headers
        assert "GFMY_NONCE" not in page
        assert "window.location = url;" in page
        assert "__GFMY" not in page


# -------------------------------- WebSocket ---------------------------------

_SHARE = "googlefindmy/map/share_info"
_LIST = "googlefindmy/map/links/list"
_CREATE = "googlefindmy/map/links/create"
_REVOKE = "googlefindmy/map/links/revoke"
_REVOKE_OLDER = "googlefindmy/map/links/revoke_older"
_REVOKE_ALL = "googlefindmy/map/links/revoke_all"
_NEW = {"entry_id": "entry-1", "device_id": _DEVICE, "name": "Holiday", "days": 7}


@pytest.fixture
async def ask(world: _World, hass_ws_client: Any, hass_storage: Any) -> Get:
    """Send a command; as an administrator unless a token is given."""

    from homeassistant.components import websocket_api

    from custom_components.googlefindmy import map_websocket

    assert await websocket_api.async_setup(world.hass, {})
    map_websocket.async_register_map_commands(world.hass)
    await world.map_access.async_prepare_public_links(world.hass, world.entry)

    async def _ask(command: str, token: str | None = None, **data: Any) -> Any:
        client = await (
            hass_ws_client(world.hass, token) if token else hass_ws_client(world.hass)
        )
        await client.send_json_auto_id({"type": command, **data})
        return await client.receive_json()

    return _ask


async def _create(ask: Get, **changes: Any) -> str:
    answer = await ask(_CREATE, **{**_NEW, **changes})
    assert answer["success"], answer
    return str(answer["result"]["link_id"])


async def _list(ask: Get) -> dict[str, Any]:
    return dict((await ask(_LIST))["result"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("command", "data"),
    [
        (_LIST, {}),
        (_CREATE, _NEW),
        (_REVOKE, {"link_id": "a" * 32}),
        (_REVOKE_OLDER, {"entry_id": "entry-1"}),
        (_REVOKE_ALL, {}),
    ],
)
async def test_only_an_admin_manages_public_links(
    world: _World,
    ask: Get,
    hass_read_only_user: Any,
    hass_read_only_access_token: str,
    command: str,
    data: dict[str, Any],
) -> None:
    hass_read_only_user.mock_policy({"entities": {"all": True}})
    answer = await ask(command, hass_read_only_access_token, **data)
    assert answer["error"]["code"] == "unauthorized"
    assert world.entry.options["map_link_generation"] == LINK_GENERATION
    assert (await _list(ask))["links"] == []


@pytest.mark.asyncio
async def test_the_share_dialog_of_a_user_and_of_an_admin(
    world: _World,
    ask: Get,
    hass_read_only_user: Any,
    hass_read_only_access_token: str,
) -> None:
    target = {"entry_id": "entry-1", "device_id": _DEVICE}
    hass_read_only_user.mock_policy({"entities": {}})
    refused = await ask(_SHARE, hass_read_only_access_token, **target)
    assert refused["error"]["code"] == "not_found"
    hass_read_only_user.mock_policy({"entities": {"entity_ids": {_TRACKER: True}}})
    for token, admin_rights in ((hass_read_only_access_token, False), (None, True)):
        info = (await ask(_SHARE, token, language="de-DE", **target))["result"]
        labels = info.pop("labels")
        assert labels["share"] == "Teilen"
        assert info == {
            "language": "de",
            "rtl": False,
            "entry_id": "entry-1",
            "device_id": _DEVICE,
            "device_name": f"Name of {_DEVICE}",
            "dashboard_path": f"/googlefindmy-map/entry-1/{_DEVICE}",
            "can_manage": admin_rights,
        }
    world.hass.config.language = "he"
    info = (await ask(_SHARE, **target))["result"]
    assert (info["language"], info["rtl"]) == ("he", True)


@pytest.mark.asyncio
async def test_every_missing_device_is_the_same_error(world: _World, ask: Get) -> None:
    from homeassistant.helpers import device_registry as dr
    from homeassistant.helpers import entity_registry as er

    second = world.add_entry("entry-2")
    world.add_tracker(second, "device-b", "tag_b")
    er.async_get(world.hass).async_get_or_create(
        "device_tracker", _DOMAIN, "entry-1:tracker:lone", config_entry=world.entry
    )
    service = dr.async_get(world.hass).async_get_or_create(
        config_entry_id="entry-1", identifiers={("other", "x")}
    )
    er.async_get(world.hass).async_get_or_create(
        "device_tracker",
        _DOMAIN,
        "entry-1:tracker:foreign",
        config_entry=world.entry,
        device_id=service.id,
    )
    expected = (await ask(_SHARE, entry_id="unknown", device_id=_DEVICE))["error"]
    assert expected["code"] == "not_found"

    async def _both(entry_id: str, device_id: str) -> None:
        target = {"entry_id": entry_id, "device_id": device_id}
        assert (await ask(_SHARE, **target))["error"] == expected
        assert (await ask(_CREATE, **{**_NEW, **target}))["error"] == expected

    for device_id in ("no-such-device", "device-b", "lone", "foreign"):
        await _both("entry-1", device_id)
    world.set_options(map_view_enabled=False)
    await _both("entry-1", _DEVICE)


@pytest.mark.asyncio
async def test_a_tracker_whose_device_is_gone_gets_no_link(
    world: _World, ask: Get, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An entity can still name a device that was just removed."""

    from homeassistant.helpers import device_registry as dr

    registry = dr.async_get(world.hass)
    assert (await ask(_SHARE, entry_id="entry-1", device_id=_DEVICE))["success"]
    monkeypatch.setattr(type(registry), "async_get", lambda _self, _device_id: None)
    answer = await ask(_CREATE, **_NEW)
    assert answer["error"]["code"] == "not_found"


@pytest.mark.asyncio
async def test_a_tracker_that_its_own_id_does_not_lead_back_to_gets_no_link(
    world: _World, ask: Get
) -> None:
    """A link for an ambiguous id could open the map of another device."""

    from homeassistant.helpers import device_registry as dr
    from homeassistant.helpers import entity_registry as er

    entity = er.async_get(world.hass).async_get(_TRACKER)
    dr.async_get(world.hass).async_update_device(
        entity.device_id, new_identifiers={(_DOMAIN, "entry-1:renamed")}
    )
    answer = await ask(_CREATE, **_NEW)
    assert answer["error"]["code"] == "not_found"


@pytest.mark.asyncio
async def test_a_created_link_opens_its_device_only(
    world: _World, ask: Get, nobody: Get
) -> None:
    world.hass.config.external_url = "https://ha.example/"
    world.add_tracker(world.entry, "device-b", "tag_b")
    before = int(time.time())
    link_id = await _create(ask, name=" Oma,\n Urlaub ")
    listed = await _list(ask)

    assert listed["available"] is True
    assert listed["base_url"] == "https://ha.example"
    assert before <= listed["now"] <= time.time()
    (link,) = listed["links"]
    created, path = link["created_at"], link["path"]
    assert before <= created <= time.time()
    assert link == {
        "link_id": link_id,
        "entry_id": "entry-1",
        "account": world.entry.title,
        "device_id": _DEVICE,
        "device_name": f"Name of {_DEVICE}",
        "name": "Oma, Urlaub",
        "created_at": created,
        "expires_at": created + 7 * 86400,
        "path": f"/api/googlefindmy/map/{_DEVICE}?token={link_token(link_id)}",
        "revoked": False,
    }
    client = nobody.__closure__[0].cell_contents  # type: ignore[attr-defined]
    assert (await client.get(path)).status == 200
    token = link_token(link_id)
    assert (await nobody("device-b", token=token)).status == 401
    assert (await nobody("device-b", token=world.token)).status == 200


@pytest.mark.asyncio
@pytest.mark.parametrize("spelling", [_DEVICE, f"tracker:{_DEVICE}"])
async def test_every_spelling_of_a_device_id_becomes_the_same_link(
    world: _World, ask: Get, spelling: str
) -> None:
    await _create(ask, device_id=spelling)
    (link,) = (await _list(ask))["links"]
    assert link["device_id"] == _DEVICE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes",
    [
        {"days": 0},
        {"days": 8},
        {"days": 7.0},
        {"days": "7"},
        {"name": " "},
        {"name": "x" * 65},
        {"name": 5},
    ],
)
async def test_an_unusable_name_or_duration_is_refused(
    ask: Get, changes: dict[str, Any]
) -> None:
    answer = await ask(_CREATE, **{**_NEW, **changes})
    assert answer["error"]["code"] == "invalid_format"
    assert (await _list(ask))["links"] == []


@pytest.mark.asyncio
async def test_a_duration_has_to_be_named(ask: Get) -> None:
    data = {key: value for key, value in _NEW.items() if key != "days"}
    assert (await ask(_CREATE, **data))["error"]["code"] == "invalid_format"
    await _create(ask, days=None)
    (link,) = (await _list(ask))["links"]
    assert link["expires_at"] is None


@pytest.mark.asyncio
async def test_links_are_revoked_one_by_one(
    world: _World, ask: Get, nobody: Get
) -> None:
    first, second = await _create(ask, name="A"), await _create(ask, name="B")
    assert (await ask(_REVOKE, link_id=first))["result"] == {"saved": True}
    assert (await nobody(token=link_token(first))).status == 401
    assert (await nobody(token=link_token(second))).status == 200
    assert (await nobody(token=world.token)).status == 200
    assert (await ask(_REVOKE, link_id=first))["error"]["code"] == "not_found"
    assert [link["name"] for link in (await _list(ask))["links"]] == ["B"]


@pytest.mark.asyncio
async def test_older_links_are_listed_and_revoked_per_account(
    world: _World, ask: Get, nobody: Get
) -> None:
    second = world.add_entry("entry-2", map_view_token_expiration=True)
    world.add_tracker(second, "device-b", "tag_b")
    world.add_entry("entry-3", map_link_generation=None)
    kept = await _create(ask)
    assert (await _list(ask))["older"] == [
        {"entry_id": "entry-1", "account": world.entry.title, "expires": False},
        {"entry_id": "entry-2", "account": second.title, "expires": True},
    ]
    older = world.token
    answer = await ask(_REVOKE_OLDER, entry_id="entry-1")
    assert answer["result"] == {"saved": True}
    assert (await nobody(token=older)).status == 401
    assert (await nobody(token=link_token(kept))).status == 200
    assert [x["entry_id"] for x in (await _list(ask))["older"]] == ["entry-2"]
    for entry_id in ("entry-1", "entry-3", "unknown"):
        answer = await ask(_REVOKE_OLDER, entry_id=entry_id)
        assert answer["error"]["code"] == "not_found"


@pytest.mark.asyncio
async def test_everything_is_revoked_for_all_accounts(
    world: _World, ask: Get, nobody: Get
) -> None:
    second = world.add_entry("entry-2")
    world.add_tracker(second, "device-b", "tag_b")
    first = await _create(ask)
    await _create(ask, entry_id="entry-2", device_id="device-b")
    older = world.token
    assert (await ask(_REVOKE_ALL))["result"] == {"saved": True}
    listed = await _list(ask)
    assert listed["links"] == listed["older"] == []
    for token in (first, link_token(first), older):
        assert (await nobody(token=token)).status == 401


@pytest.mark.asyncio
async def test_a_failed_write_is_reported(
    world: _World, ask: Get, monkeypatch: pytest.MonkeyPatch
) -> None:
    from custom_components.googlefindmy import map_links

    link_id = await _create(ask)

    async def _fail(*_args: Any) -> bool:
        return False

    with monkeypatch.context() as broken:
        broken.setattr(map_links, "_async_save", _fail)
        assert (await ask(_CREATE, **_NEW))["error"]["code"] == "not_saved"
        assert (await ask(_REVOKE, link_id=link_id))["result"] == {"saved": False}
        (link,) = (await _list(ask))["links"]
        assert (link["link_id"], link["path"], link["revoked"]) == (link_id, None, True)
    assert (await ask(_REVOKE, link_id=link_id))["result"] == {"saved": True}
    assert (await _list(ask))["links"] == []


@pytest.mark.asyncio
async def test_links_that_could_not_be_read_are_not_shown_as_none(
    world: _World, ask: Get, monkeypatch: pytest.MonkeyPatch
) -> None:
    from homeassistant.helpers.network import NoURLAvailableError

    from custom_components.googlefindmy import map_websocket

    def _no_url(*_args: Any, **_kwargs: Any) -> str:
        raise NoURLAvailableError

    monkeypatch.setattr(map_websocket, "get_url", _no_url)
    world.hass.data[_DOMAIN]["map_links"].loaded = False
    listed = await _list(ask)
    assert listed["available"] is False
    assert listed["base_url"] is None
    assert (await ask(_CREATE, **_NEW))["error"]["code"] == "unavailable"


@pytest.mark.asyncio
async def test_a_link_outlives_its_device_in_the_list(world: _World, ask: Get) -> None:
    """Otherwise nobody could revoke it before the device comes back."""

    from homeassistant.helpers import entity_registry as er

    await _create(ask)
    er.async_get(world.hass).async_remove(_TRACKER)
    (link,) = (await _list(ask))["links"]
    assert link["device_name"] is None
    assert link["account"] == world.entry.title


# ---------------------------------- Panel -----------------------------------


@pytest.mark.asyncio
async def test_the_panel_is_registered_once_and_removed_with_the_last_entry(
    world: _World, nobody: Get, caplog: pytest.LogCaptureFixture
) -> None:
    import asyncio

    from custom_components.googlefindmy import map_panel

    hass, bucket = world.hass, world.hass.data[_DOMAIN]
    await map_panel.async_ensure_map_panel(hass, bucket)
    assert "frontend_panels" not in hass.data  # no frontend, no panel

    hass.config.components.add("frontend")
    # Home Assistant sets the entries of a domain up at the same time.
    await asyncio.gather(
        *(map_panel.async_ensure_map_panel(hass, bucket) for _ in range(2))
    )
    panel = hass.data["frontend_panels"]["googlefindmy-map"]
    assert panel.require_admin is False
    assert panel.sidebar_title is None
    module_url = panel.config["_panel_custom"]["module_url"]
    client = nobody.__closure__[0].cell_contents  # type: ignore[attr-defined]
    response = await client.get(module_url)
    assert response.status == 200
    assert "javascript" in response.headers["Content-Type"]
    assert panel.config["_panel_custom"]["name"] in await response.text()

    map_panel.async_remove_map_panel(hass, bucket)
    assert "googlefindmy-map" not in hass.data["frontend_panels"]
    map_panel.async_remove_map_panel(hass, bucket)
    # After a reload the panel comes back; the static path was never gone.
    await map_panel.async_ensure_map_panel(hass, bucket)
    assert "googlefindmy-map" in hass.data["frontend_panels"]
    assert not [r for r in caplog.records if r.levelname in {"WARNING", "ERROR"}]


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["static", "panel"])
async def test_a_failed_registration_is_logged_and_tried_again(
    world: _World,
    step: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from custom_components.googlefindmy import map_panel

    hass, bucket = world.hass, world.hass.data[_DOMAIN]
    hass.config.components.add("frontend")

    async def _fail(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("no")

    with monkeypatch.context() as broken:
        if step == "static":
            broken.setattr(hass.http, "async_register_static_paths", _fail)
        else:
            broken.setattr(map_panel.panel_custom, "async_register_panel", _fail)
        await map_panel.async_ensure_map_panel(hass, bucket)
    assert "The map panel could not be registered" in caplog.text
    assert "googlefindmy-map" not in hass.data.get("frontend_panels", {})

    await map_panel.async_ensure_map_panel(hass, bucket)
    assert "googlefindmy-map" in hass.data["frontend_panels"]
