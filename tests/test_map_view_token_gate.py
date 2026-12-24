# tests/test_map_view_token_gate.py
"""Who gets past the three map views, and what everybody else sees.

Every case runs against the map page, the redirect and the tile-token endpoint,
so none of them can drift from the shared check. A refusal has to be identical
whatever the reason: it must not tell a wrong token from an expired one, a
revoked one, or a genuine one of an entry that switched Map View off.
"""

from __future__ import annotations

import hashlib
from collections import deque
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy import map_access, map_view
from custom_components.googlefindmy.const import DOMAIN, map_token_secret_seed
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.map_access import (
    FakeMapRequest,
    arm_map_links,
    enable_map_links,
    expected_token,
    install_map_secret,
    share_token,
)

_WEEK = 7 * 24 * 60 * 60
_NOW = 3000 * _WEEK + 1000
_DEVICE = "device123"
_TILES_HEADER = "X-GoogleFindMy-Map-Token"

Call = Callable[[Any, str | None], Awaitable[Any]]


async def _page(hass: Any, token: str | None) -> Any:
    query = {} if token is None else {"token": token}
    return await map_view.GoogleFindMyMapView(hass).get(FakeMapRequest(query), _DEVICE)


async def _redirect(hass: Any, token: str | None) -> Any:
    query = {} if token is None else {"token": token}
    try:
        return await map_view.GoogleFindMyMapRedirectView(hass).get(
            FakeMapRequest(query), _DEVICE
        )
    except map_view.web.HTTPFound as redirect:
        return redirect


async def _tiles(hass: Any, token: str | None) -> Any:
    headers = {} if token is None else {_TILES_HEADER: token}
    return await map_view.GoogleFindMyMapTilesTokenView(hass).get(
        FakeMapRequest(headers=headers)
    )


_VIEWS = [
    pytest.param(_page, 200, id="page"),
    pytest.param(_redirect, 302, id="redirect"),
    pytest.param(_tiles, 200, id="tiles"),
]


@pytest.fixture(autouse=True)
def _environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(map_access.time, "time", lambda: _NOW)
    monkeypatch.setattr(map_view, "_resolve_coordinator_class", lambda: SimpleNamespace)
    registry = SimpleNamespace(
        entities={}, async_get_entity_id=lambda *_: None, async_get=lambda _id: None
    )
    monkeypatch.setattr(map_view.er, "async_get", lambda _hass: registry)


async def _run(func: Any, *args: Any) -> Any:
    return func(*args)


def _hass(*entries: Any) -> Any:
    hass = SimpleNamespace(
        data={"core.uuid": "test-ha", "map_tiles": deque(["b" * 64], maxlen=2)},
        config_entries=SimpleNamespace(
            async_entries=lambda domain: list(entries) if domain == DOMAIN else []
        ),
        async_add_executor_job=_run,
    )
    arm_map_links(hass)
    return hass


def _entry(**options: Any) -> Any:
    return make_config_entry(entry_id="entry-id", options=options)


def _seen(response: Any) -> tuple[int, Any, dict[str, str]]:
    return response.status, response.body, dict(response.headers)


async def _assert_refused(call: Call, hass: Any, token: str | None) -> None:
    """The answer is a 401, byte for byte the one a made-up token gets."""

    refused = await call(hass, token)
    assert refused.status == 401
    assert _seen(refused) == _seen(await call(_hass(_entry()), "0" * 64))


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "status"), _VIEWS)
async def test_a_genuine_token_is_served(call: Call, status: int) -> None:
    entry = _entry()
    hass = _hass(entry)
    response = await call(hass, share_token(hass, entry))
    assert response.status == status


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "_status"), _VIEWS)
@pytest.mark.parametrize("token", [None, "", "0" * 64, "\u00e4", "\udcff"])
async def test_a_missing_or_wrong_token_is_refused(
    call: Call, _status: int, token: str | None
) -> None:
    await _assert_refused(call, _hass(_entry()), token)


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "_status"), _VIEWS)
async def test_the_computable_token_of_earlier_versions_is_refused(
    call: Call, _status: int
) -> None:
    """It needed nothing but the instance UUID and the config entry id."""

    seed = map_token_secret_seed("test-ha", "entry-id", False)
    digest = hashlib.sha256(seed.encode()).hexdigest()
    hass = _hass(_entry())
    await _assert_refused(call, hass, digest[:16])
    await _assert_refused(call, hass, digest)


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "_status"), _VIEWS)
async def test_a_genuine_token_is_refused_while_map_view_is_off(
    call: Call, _status: int
) -> None:
    entry = _entry(map_view_enabled=False)
    hass = _hass(entry)
    await _assert_refused(call, hass, share_token(hass, entry))


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "_status"), _VIEWS)
async def test_nothing_is_served_without_a_loaded_secret(
    call: Call, _status: int
) -> None:
    entry = _entry()
    hass = _hass(entry)
    token = share_token(hass, entry)
    install_map_secret(hass, None)
    await _assert_refused(call, hass, token)
    del hass.data[DOMAIN]
    await _assert_refused(call, hass, token)
    assert map_access.current_map_token(hass, entry) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "_status"), _VIEWS)
@pytest.mark.parametrize("generation", [None, "", "short", "Z" * 32, 7])
async def test_nothing_is_served_without_a_usable_generation(
    call: Call, _status: int, generation: Any
) -> None:
    entry = _entry()
    hass = _hass(entry)
    entry.options = {"map_link_generation": generation}
    seed = map_token_secret_seed("test-ha", "entry-id", False)
    await _assert_refused(call, hass, expected_token(seed, str(generation)))
    assert map_access.current_map_token(hass, entry) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(("call", "status"), _VIEWS)
@pytest.mark.parametrize(
    ("weeks_ago", "accepted"), [(0, True), (1, True), (2, False), (-1, False)]
)
async def test_expiring_tokens_live_for_this_week_and_the_last(
    call: Call, status: int, weeks_ago: int, accepted: bool
) -> None:
    hass = _hass(_entry(map_view_token_expiration=True))
    token = expected_token(
        map_token_secret_seed("test-ha", "entry-id", True, now=_NOW - weeks_ago * _WEEK)
    )
    if accepted:
        assert (await call(hass, token)).status == status
    else:
        await _assert_refused(call, hass, token)


@pytest.mark.parametrize("expires", [False, True])
def test_the_issued_token_is_the_documented_one_and_is_accepted(expires: bool) -> None:
    entry = _entry(map_view_token_expiration=expires)
    hass = _hass(entry)
    issued = map_access.current_map_token(hass, entry)
    seed = map_token_secret_seed("test-ha", "entry-id", expires, now=_NOW)
    assert issued == expected_token(seed)
    assert len(issued) == 64
    assert map_access.resolve_entry_by_token(hass, issued) is entry


def test_switching_expiration_on_ends_the_static_token() -> None:
    entry = _entry()
    hass = _hass(entry)
    static = share_token(hass, entry)
    entry.options = {**entry.options, "map_view_token_expiration": True}
    assert map_access.resolve_entry_by_token(hass, static) is None


def test_a_token_belongs_to_one_entry_and_one_installation() -> None:
    """Entries with the same generation still have different tokens."""

    first, second = make_config_entry(entry_id="a"), make_config_entry(entry_id="b")
    hass = _hass(first, second)
    token = share_token(hass, second)
    assert token != share_token(hass, first)
    assert map_access.resolve_entry_by_token(hass, token) is second
    install_map_secret(hass, b"\x01" * 32)
    assert map_access.resolve_entry_by_token(hass, token) is None


def test_a_new_generation_revokes_one_entry_only() -> None:
    first, second = make_config_entry(entry_id="a"), make_config_entry(entry_id="b")
    hass = _hass(first, second)
    revoked, kept = share_token(hass, first), share_token(hass, second)
    enable_map_links(first, "f" * 32)
    assert map_access.resolve_entry_by_token(hass, revoked) is None
    assert map_access.resolve_entry_by_token(hass, kept) is second


@pytest.mark.parametrize(
    ("url", "ours"),
    [
        ("https://ha.example/api/googlefindmy/map/a?token=x", True),
        ("/api/googlefindmy/redirect_map/a?start=1&token=x", True),
        ("https://ha.example/api/googlefindmy/map/a", False),
        ("https://ha.example/other/api/googlefindmy/map/a?token=x", False),
        ("https://vendor.example/?u=/api/googlefindmy/map/a&token=x", False),
        ("http://[broken/api/googlefindmy/map/a?token=x", False),
        (None, False),
    ],
)
def test_only_our_own_tokenized_links_count_as_map_links(url: Any, ours: bool) -> None:
    assert map_access.is_map_link(url) is ours
