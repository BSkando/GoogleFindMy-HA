# tests/helpers/map_access.py
"""Doubles and an independent oracle for the access check of the map views.

``expected_token`` recomputes the documented formula with ``hmac`` instead of
calling the module under test, so a changed derivation fails the tests that use
it. ``arm_map_links`` puts a stub into the state of an installation with older
links: a loaded installation secret and a link generation on every entry.
``install_map_links`` adds public links that have a record.
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Mapping
from typing import Any

from custom_components.googlefindmy import map_links
from custom_components.googlefindmy.const import DOMAIN, map_token_secret_seed
from custom_components.googlefindmy.map_access import MapAccessState
from custom_components.googlefindmy.map_links import MapLink, MapLinksState

MAP_SECRET = bytes(range(32))
LINK_GENERATION = "0123456789abcdef" * 2


class FakeMapRequest(dict[str, Any]):
    """The parts of a request the map views read.

    The mapping itself holds what the authentication middleware of Home Assistant
    leaves on a request.
    """

    def __init__(
        self,
        query: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__()
        self.query = dict(query or {})
        self.headers = dict(headers or {})


def install_map_secret(hass: Any, secret: bytes | None = MAP_SECRET) -> None:
    """Put a loaded secret (``None``: a failed load) into ``hass.data``."""

    hass.data.setdefault(DOMAIN, {})["map_access"] = MapAccessState(secret=secret)


def enable_map_links(entry: Any, generation: str = LINK_GENERATION) -> None:
    """Give ``entry`` a link generation, without touching ``map_view_enabled``."""

    entry.options = {**entry.options, "map_link_generation": generation}


def arm_map_links(hass: Any) -> None:
    """Install the secret and give every entry of the domain a generation."""

    install_map_secret(hass)
    for entry in hass.config_entries.async_entries(DOMAIN):
        enable_map_links(entry)


def make_link(link_id: str = "a" * 32, **changes: Any) -> MapLink:
    """Return the record of a public link that does not expire."""

    values: dict[str, Any] = {
        "link_id": link_id,
        "entry_id": "entry-1",
        "device_id": "device-a",
        "name": "Holiday",
        "created_at": 1_700_000_000,
        "expires_at": None,
        **changes,
    }
    return MapLink(**values)


def install_map_links(hass: Any, *links: MapLink) -> None:
    """Put a loaded store with ``links`` into ``hass.data``."""

    hass.data.setdefault(DOMAIN, {})["map_links"] = MapLinksState(
        store=map_links._store(hass),
        loaded=True,
        secret_id="id",
        links={link.link_id: link for link in links},
    )


def link_token(link_id: str, secret: bytes = MAP_SECRET) -> str:
    """Return the token of a public link by the documented formula."""

    return hmac.new(secret, f"link:{link_id}".encode(), hashlib.sha256).hexdigest()


def expected_token(
    seed: str, generation: str = LINK_GENERATION, secret: bytes = MAP_SECRET
) -> str:
    """Return the share token for ``seed`` by the documented formula."""

    return hmac.new(secret, f"{seed}:{generation}".encode(), hashlib.sha256).hexdigest()


def share_token(hass: Any, entry: Any) -> str:
    """Return the non-expiring share token of an armed ``entry``."""

    return expected_token(
        map_token_secret_seed(hass.data["core.uuid"], entry.entry_id, False)
    )
