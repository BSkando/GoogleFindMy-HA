# tests/test_map_view_token_compare.py
"""The share token is compared in constant time and never raises.

``resolve_public_access`` decides who may read a map. The token is taken
from the query string, so the comparison must not leak through its timing how
much of a guess matched, and no token, however odd, may turn the refusal into
a server error. ``hmac.compare_digest`` raises ``TypeError`` for a ``str`` with
non-ASCII characters, so the comparison runs on bytes; these tests pin both.
"""

from __future__ import annotations

from collections import deque
from typing import Any

import pytest

from custom_components.googlefindmy import map_access, map_view
from custom_components.googlefindmy.const import (
    DOMAIN,
    OPT_MAP_VIEW_ENABLED,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.map_access import arm_map_links, share_token


class _StubConfigEntries:
    def __init__(self, entries: list[Any]) -> None:
        self._entries = entries

    def async_entries(self, domain: str) -> list[Any]:
        return list(self._entries) if domain == DOMAIN else []


class _StubHass:
    def __init__(self, entries: list[Any]) -> None:
        self.data: dict[str, Any] = {
            "core.uuid": "test-ha",
            "map_tiles": deque(maxlen=2),
        }
        self.config_entries = _StubConfigEntries(entries)
        arm_map_links(self)

    async def async_add_executor_job(self, func: Any, *args: Any) -> Any:
        return func(*args)


def _setup() -> tuple[_StubHass, Any, str]:
    entry = make_config_entry(
        entry_id="entry-id",
        runtime_data=None,
        options={OPT_MAP_VIEW_ENABLED: True},
    )
    hass = _StubHass([entry])
    return hass, entry, share_token(hass, entry)


def test_valid_token_resolves_its_entry_through_compare_digest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hass, entry, token = _setup()
    calls: list[tuple[bytes, bytes]] = []
    real = map_access.hmac.compare_digest

    def _recording(a: bytes, b: bytes) -> bool:
        calls.append((a, b))
        return real(a, b)

    monkeypatch.setattr(map_access.hmac, "compare_digest", _recording)
    assert map_access.resolve_public_access(hass, token) == (
        map_access.PublicAccess(entry, None)
    )
    assert (token.encode("utf-8"), token.encode("utf-8")) in calls


@pytest.mark.parametrize(
    "guess",
    ["", "0" * 64, "\u00e4" * 64, "token\udcff", "\u2028"],
    ids=["empty", "wrong-hex", "non-ascii", "lone-surrogate", "line-separator"],
)
def test_any_wrong_token_is_refused_without_raising(guess: str) -> None:
    hass, _entry, _token = _setup()
    assert map_access.resolve_public_access(hass, guess) is None


_ACCEPTED = ("a" * 64, "b" * 64, "c" * 64)


@pytest.mark.parametrize("token", _ACCEPTED, ids=["match-a", "match-b", "match-c"])
def test_every_accepted_token_goes_through_compare_digest(
    monkeypatch: pytest.MonkeyPatch, token: str
) -> None:
    calls: list[tuple[bytes, bytes]] = []
    real = map_access.hmac.compare_digest

    def _recording(a: bytes, b: bytes) -> bool:
        calls.append((a, b))
        return real(a, b)

    monkeypatch.setattr(map_access.hmac, "compare_digest", _recording)
    accepted = set(_ACCEPTED)

    assert map_access._token_matches(token, accepted) is True
    # No early exit: every candidate is compared, wherever the match sits in
    # the set's iteration order. One case per element, so for any hash seed
    # one of them has its match first.
    assert len(calls) == len(accepted)
    assert all(isinstance(a, bytes) and isinstance(b, bytes) for a, b in calls)


@pytest.mark.asyncio
async def test_map_endpoint_refuses_a_non_ascii_token_with_401() -> None:
    hass, _entry, _token = _setup()
    view = map_view.GoogleFindMyMapView(hass)

    class _Request:
        query = {"token": "\u00e4" * 64}

    response = await view.get(_Request(), "device123")  # type: ignore[arg-type]
    assert response.status == 401
