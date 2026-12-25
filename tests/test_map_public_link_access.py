# tests/test_map_public_link_access.py
"""What a public link with a record opens: its own device, until it ends.

Every case runs against the map page, the redirect and the tile-token endpoint. A
refusal is the one a made-up token gets, whatever the reason.
"""

from __future__ import annotations

from typing import Any

import pytest

from custom_components.googlefindmy import map_access, map_links
from custom_components.googlefindmy.const import DOMAIN
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.map_access import (
    FakeMapRequest,
    expected_token,
    install_map_links,
    install_map_secret,
    link_token,
    make_link,
)
from tests.test_map_view_token_gate import (
    _NOW,
    _VIEWS,
    Call,
    _assert_refused,
    _environment,  # noqa: F401 - autouse fixture of the shared views
    _hass,
    map_view,
)

_DEVICE = "device123"
_LINK_ID = "a" * 32


def _world(*links: Any, **options: Any) -> Any:
    hass = _hass(make_config_entry(entry_id="entry-id", options=options))
    # A new installation: no older links.
    for entry in hass.config_entries.async_entries(DOMAIN):
        entry.options = dict(options)
    install_map_links(hass, *links)
    return hass


def _link(link_id: str = _LINK_ID, **changes: Any) -> Any:
    return make_link(
        link_id, **{"entry_id": "entry-id", "device_id": _DEVICE} | changes
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "status"), _VIEWS)
async def test_without_a_link_nothing_opens_and_with_one_its_token_does(
    call: Call, status: int
) -> None:
    empty = _world()
    for token in (None, "0" * 64, link_token(_LINK_ID), expected_token("x")):
        await _assert_refused(call, empty, token)
    hass = _world(_link())
    assert (await call(hass, link_token(_LINK_ID))).status == status
    # The id alone is what the file on the disk gives away.
    await _assert_refused(call, hass, _LINK_ID)


@pytest.mark.asyncio
@pytest.mark.parametrize("view", ["map", "redirect"])
@pytest.mark.parametrize(
    "asked", ["device-b", "123", f"entry-id:{_DEVICE}", _DEVICE.upper(), ""]
)
async def test_a_link_opens_no_other_device(view: str, asked: str) -> None:
    """Exactly its own: the search for a tracker accepts parts of an id."""

    hass = _world(_link())
    views = {
        "map": map_view.GoogleFindMyMapView,
        "redirect": map_view.GoogleFindMyMapRedirectView,
    }
    request = FakeMapRequest({"token": link_token(_LINK_ID)})
    response = await views[view](hass).get(request, asked)
    wrong = await views[view](hass).get(FakeMapRequest({"token": "0" * 64}), asked)
    assert response.status == 401
    assert (response.body, response.headers) == (wrong.body, wrong.headers)


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "status"), _VIEWS)
async def test_an_ended_link_is_refused_and_the_other_one_goes_on(
    call: Call, status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    hass = _world(_link(expires_at=_NOW + 10), _link("b" * 32), _link("c" * 32))

    async def _saved(*_args: Any) -> bool:
        return True

    monkeypatch.setattr(map_links, "_async_save", _saved)
    first, second, third = (link_token(x * 32) for x in "abc")
    assert (await call(hass, first)).status == status
    monkeypatch.setattr(map_links.time, "time", lambda: _NOW + 10)
    await _assert_refused(call, hass, first)
    await map_links.async_revoke_links(hass, link_id="b" * 32)
    await _assert_refused(call, hass, second)
    assert (await call(hass, third)).status == status


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "_status"), _VIEWS)
async def test_a_link_needs_its_entry_the_map_and_the_secret(
    call: Call, _status: int
) -> None:
    token = link_token(_LINK_ID)
    await _assert_refused(call, _world(_link(), map_view_enabled=False), token)
    await _assert_refused(call, _world(_link(entry_id="removed")), token)
    hass = _world(_link())
    install_map_secret(hass, None)
    await _assert_refused(call, hass, token)
    install_map_secret(hass, b"\x01" * 32)
    await _assert_refused(call, hass, token)


def test_the_address_of_a_link() -> None:
    hass = _world()
    link = _link(device_id="a/b?c")
    assert map_access.public_link_path(hass, link) == (
        f"/api/googlefindmy/map/a%2Fb%3Fc?token={link_token(_LINK_ID)}"
    )
    install_map_secret(hass, None)
    assert map_access.public_link_path(hass, link) is None
