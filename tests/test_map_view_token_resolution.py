# tests/test_map_view_token_resolution.py
"""Resolving a share token compares it against every entry and every link.

``resolve_public_access`` must not return at the first match: the time it spends
would then tell what a token belongs to and whether it matched anything.
The tests count the comparisons for every position of the match and for no
match at all.
"""

from __future__ import annotations

from collections import deque
from typing import Any

import pytest

from custom_components.googlefindmy import map_access
from custom_components.googlefindmy.const import (
    DOMAIN,
    OPT_MAP_VIEW_ENABLED,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.map_access import (
    arm_map_links,
    install_map_links,
    link_token,
    make_link,
    share_token,
)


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


def _entries(count: int) -> list[Any]:
    return [
        make_config_entry(
            entry_id=f"entry-{index}",
            runtime_data=None,
            options={OPT_MAP_VIEW_ENABLED: index != 1},
        )
        for index in range(count)
    ]


@pytest.mark.parametrize("position", [0, 1, 2, 3, 4, None])
def test_everything_is_compared_wherever_the_match_is(
    monkeypatch: pytest.MonkeyPatch, position: int | None
) -> None:
    entries = _entries(3)
    hass = _StubHass(entries)
    links = [
        make_link("a" * 32, entry_id="entry-2"),
        make_link("b" * 32, entry_id="entry-0"),
    ]
    install_map_links(hass, *links)
    expected: Any = [
        *(map_access.PublicAccess(entry, None) for entry in entries),
        map_access.PublicAccess(entries[2], "device-a"),
        map_access.PublicAccess(entries[0], "device-a"),
    ]
    tokens = [share_token(hass, entry) for entry in entries]
    tokens += [link_token(link.link_id) for link in links]

    calls: list[set[str]] = []
    real = map_access._token_matches

    def _counting(auth_token: str, accepted: set[str]) -> bool:
        calls.append(accepted)
        return real(auth_token, accepted)

    monkeypatch.setattr(map_access, "_token_matches", _counting)
    token = "0" * 64 if position is None else tokens[position]
    resolved = map_access.resolve_public_access(hass, token)  # type: ignore[arg-type]

    assert len(calls) == len(entries) + len(links)
    # The entry with Map View off (position 1) resolves as well; refusing it is the
    # caller's job.
    assert resolved == (None if position is None else expected[position])


def test_the_first_match_wins_when_two_entries_accept_the_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entries = _entries(3)
    hass = _StubHass(entries)
    shared = {"f" * 64}
    monkeypatch.setattr(
        map_access,
        "_accepted_map_tokens",
        lambda _hass, entry: shared if entry.entry_id != "entry-0" else {"e" * 64},
    )

    resolved = map_access.resolve_public_access(hass, "f" * 64)  # type: ignore[arg-type]

    assert resolved == map_access.PublicAccess(entries[1], None)
