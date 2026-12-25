# custom_components/googlefindmy/map_access.py
"""Who may open the map, and the links that lead to it.

There are two ways in. A signed-in Home Assistant user opens the panel under
``panel_path``; the map view checks the read permission for the device. Anybody
else needs a public link with a token. The device page links to the panel, so no
token is written to the device registry, which every signed-in user can read.

There are two kinds of public link:

* A link an administrator created. It has a record in ``map_links.py`` with the one
  device it opens, a name and usually an expiry. Its token is
  ``HMAC-SHA256(secret, "link:<link id>")``.
* An *older link* from a version before those records. All of them that belong to
  one config entry share a token, ``HMAC-SHA256(secret, "<seed>:<generation>")``,
  which opens every device of the entry. The *seed*
  (``const.map_token_secret_seed``) names the entry and, with token expiration on,
  a week; the *generation* is a random value in the options of the entry. Older
  links work until somebody revokes them, which removes the generation. No version
  with this module issues them any more, and an entry without a generation has none.

The *secret* is 32 random bytes per installation, kept in a private Home Assistant
store. Without it a token cannot be computed, not even by somebody who knows the
instance UUID, the config entry id and the ids of the links.

This module is the only place that derives or compares a token. If the secret
could not be read there is no token at all: nothing is issued and every request
that relies on a token is refused.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import re
import secrets
import time
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, quote, urlsplit

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.storage import Store

from . import map_links
from .const import (
    DEFAULT_MAP_VIEW_ENABLED,
    DEFAULT_MAP_VIEW_TOKEN_EXPIRATION,
    DOMAIN,
    LEGACY_SERVICE_IDENTIFIER,
    MAP_PANEL_URL_PATH,
    OPT_MAP_LINK_GENERATION,
    OPT_MAP_VIEW_ENABLED,
    OPT_MAP_VIEW_TOKEN_EXPIRATION,
    SERVICE_DEVICE_IDENTIFIER_PREFIX,
    WEEK_SECONDS,
    map_token_secret_seed,
)
from .ha_typing import callback

_LOGGER = logging.getLogger(__name__)

# Named without "secret": the name is logged, and scanners would report the log line.
MAP_STORE_NAME = "googlefindmy_map_secret"
_MAP_STORE_VERSION = 1
_SECRET_FIELD = "secret"
_SECRET_BYTES = 32
_STATE_KEY = "map_access"
_MAP_LINK_PATHS = ("/api/googlefindmy/map/", "/api/googlefindmy/redirect_map/")
_SECRET_RE = re.compile(r"[0-9a-f]{64}")
_GENERATION_RE = re.compile(r"[0-9a-f]{32}")


@dataclass(slots=True)
class MapAccessState:
    """Installation-wide state in ``hass.data[DOMAIN]``.

    Not on ``entry.runtime_data``: one secret serves every config entry, and it
    has to outlive the reload of a single one.
    """

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    secret: bytes | None = field(default=None, repr=False)


# --------------------------------- Secret -----------------------------------


def _store(hass: HomeAssistant) -> Store[dict[str, Any]]:
    return Store(hass, _MAP_STORE_VERSION, MAP_STORE_NAME, private=True)


def _parse_secret(stored: object) -> bytes | None:
    """Return the secret from the stored payload, or ``None`` if unusable."""

    value = stored.get(_SECRET_FIELD) if isinstance(stored, Mapping) else None
    if isinstance(value, str) and _SECRET_RE.fullmatch(value):
        return bytes.fromhex(value)
    return None


async def async_load_map_secret(hass: HomeAssistant) -> None:
    """Load the installation secret, creating it if there is none.

    Home Assistant sets up the entries of a domain concurrently, so the lock
    keeps two of them from each writing a secret of their own. A store that
    cannot be read, or that holds something else, is never overwritten: a new
    secret would silently revoke every link over what may be a passing fault.
    Map links are refused instead until a later setup reads the store.

    A file with broken JSON is the exception, and not one made here: Home
    Assistant moves it aside (``.corrupt.<time>``), logs an error and reports an
    empty store, so a new secret is created.
    """

    state: MapAccessState = hass.data.setdefault(DOMAIN, {}).setdefault(
        _STATE_KEY, MapAccessState()
    )
    async with state.lock:
        if state.secret is not None:
            return
        store = _store(hass)
        try:
            stored = await store.async_load()
            if stored is None:
                await store.async_save(
                    {_SECRET_FIELD: secrets.token_bytes(_SECRET_BYTES).hex()}
                )
                # The store logs a failed write instead of raising. A secret
                # that is not on disk would revoke its links at the next start.
                stored = await store.async_load()
        except (
            HomeAssistantError,
            OSError,
            # Valid JSON that is not a store envelope.
            KeyError,
            TypeError,
            # Another store version that Home Assistant asks us to migrate.
            NotImplementedError,
        ) as err:
            _LOGGER.error(
                "The map access store could not be read or written (%s); map links "
                "are refused until the integration is reloaded successfully",
                type(err).__name__,
            )
            return
        if stored is None:
            _LOGGER.error(
                "The map access store could not be written; map links are "
                "refused until the integration is reloaded successfully"
            )
            return
        state.secret = _parse_secret(stored)
        if state.secret is None:
            _LOGGER.error(
                "The map access store has unexpected content and is left as it "
                "is; map links are refused. Delete .storage/%s while Home "
                "Assistant is stopped to start over with new links",
                MAP_STORE_NAME,
            )


async def async_remove_map_secret(hass: HomeAssistant) -> None:
    """Forget the secret in memory and on disk (the last entry was removed)."""

    hass.data.get(DOMAIN, {}).pop(_STATE_KEY, None)
    try:
        await _store(hass).async_remove()
    except OSError as err:
        _LOGGER.warning(
            "The map access store could not be deleted: %s", type(err).__name__
        )


def _map_secret(hass: HomeAssistant) -> bytes | None:
    """Return the loaded secret without any I/O."""

    state = hass.data.get(DOMAIN, {}).get(_STATE_KEY)
    return state.secret if isinstance(state, MapAccessState) else None


# --------------------------- Options of an entry ----------------------------


def is_map_view_enabled(
    options: Mapping[str, Any] | None, data: Mapping[str, Any] | None
) -> bool:
    """Return whether Map View is on for these entry options and data.

    A missing key means *on* (``DEFAULT_MAP_VIEW_ENABLED``).
    """

    return bool(
        (options or {}).get(
            OPT_MAP_VIEW_ENABLED,
            (data or {}).get(OPT_MAP_VIEW_ENABLED, DEFAULT_MAP_VIEW_ENABLED),
        )
    )


def _token_expiration_enabled(entry: ConfigEntry) -> bool:
    """Return whether the older links of ``entry`` expire."""

    return bool(
        entry.options.get(
            OPT_MAP_VIEW_TOKEN_EXPIRATION,
            entry.data.get(
                OPT_MAP_VIEW_TOKEN_EXPIRATION, DEFAULT_MAP_VIEW_TOKEN_EXPIRATION
            ),
        )
    )


def _link_generation(entry: ConfigEntry) -> str | None:
    """Return the stored link generation if it is well formed."""

    value = entry.options.get(OPT_MAP_LINK_GENERATION)
    if isinstance(value, str) and _GENERATION_RE.fullmatch(value):
        return value
    return None


def has_older_links(entry: ConfigEntry) -> bool:
    """Return whether links from before the link records may still open the map.

    Nobody recorded whether such a link was ever passed on.
    """

    return (
        is_map_view_enabled(entry.options, entry.data)
        and _link_generation(entry) is not None
    )


def older_links_expire(entry: ConfigEntry) -> bool:
    """Return whether the older links of ``entry`` end by themselves."""

    return _token_expiration_enabled(entry)


# -------------------------------- Revoking ----------------------------------


@callback
def async_revoke_older_links(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Revoke the older links of ``entry`` by removing its generation.

    From ``entry.data`` too: setup copies options it finds there back.
    """

    changes = {
        name: {k: v for k, v in stored.items() if k != OPT_MAP_LINK_GENERATION}
        for name, stored in (("options", entry.options), ("data", entry.data))
        if OPT_MAP_LINK_GENERATION in stored
    }
    if changes:
        hass.config_entries.async_update_entry(entry, **changes)


async def async_revoke_public_links(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Revoke every public link of ``entry``; return whether that is saved."""

    async_revoke_older_links(hass, entry)
    _count, saved = await map_links.async_revoke_links(hass, entry_id=entry.entry_id)
    return saved


async def async_apply_map_view_switch(
    hass: HomeAssistant, entry: ConfigEntry, new_options: Mapping[str, Any]
) -> dict[str, Any]:
    """Return the options to save, and revoke the public links if Map View is off.

    Called by every flow that saves ``map_view_enabled``. Turning Map View off and
    on again must not bring back a link that was shared before; saving any other
    change must not revoke one. The links also go when Map View is turned on: a
    version that kept them while it was off may have saved the old state.

    A failed write of the link store does not keep Map View on. The links are
    refused at once, and setup repeats the write while Map View is off.
    """

    options = dict(new_options)
    if is_map_view_enabled(options, entry.data) and is_map_view_enabled(
        entry.options, entry.data
    ):
        return options
    await async_revoke_public_links(hass, entry)
    options.pop(OPT_MAP_LINK_GENERATION, None)
    return options


async def async_prepare_public_links(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Load the public links, once the secret was loaded, for the setup of ``entry``.

    Changes the options only if Map View is off for the entry.
    """

    secret = _map_secret(hass)
    if secret is not None:
        await map_links.async_load_links(hass, _keyed_hash(secret, "map_links store"))
    if not is_map_view_enabled(entry.options, entry.data):
        await async_revoke_public_links(hass, entry)


# --------------------------------- Tokens -----------------------------------


@dataclass(frozen=True, slots=True)
class PublicAccess:
    """What a valid token opens. ``device_id`` is ``None`` for an older link."""

    entry: ConfigEntry
    device_id: str | None

    def allows(self, device_id: str) -> bool:
        """Return whether the link opens the map of ``device_id``."""

        return self.device_id is None or self.device_id == device_id


def _keyed_hash(secret: bytes, message: str) -> str:
    """Return the HMAC of ``message`` (64 hex characters)."""

    return hmac.new(secret, message.encode(), hashlib.sha256).hexdigest()


def _link_token(secret: bytes, link: map_links.MapLink) -> str:
    """Return the token of a public link that has a record."""

    return _keyed_hash(secret, f"link:{link.link_id}")


def _tokens_at(hass: HomeAssistant, entry: ConfigEntry, *times: int) -> list[str]:
    """Return the older tokens of ``entry`` valid at ``times``, or none at all."""

    secret = _map_secret(hass)
    generation = _link_generation(entry)
    if secret is None or generation is None:
        return []
    ha_uuid = str(hass.data.get("core.uuid", "ha"))
    expires = _token_expiration_enabled(entry)
    return [
        _keyed_hash(
            secret,
            map_token_secret_seed(ha_uuid, entry.entry_id, expires, now=moment)
            + f":{generation}",
        )
        for moment in (times if expires else times[:1])
    ]


def _accepted_map_tokens(hass: HomeAssistant, entry: ConfigEntry) -> set[str]:
    """Return the older tokens accepted for ``entry``.

    With expiration on: the current and the previous week, so a link does not
    die on the week boundary. Otherwise the one static token.
    """

    now = int(time.time())
    return set(_tokens_at(hass, entry, now, now - WEEK_SECONDS))


def _token_matches(auth_token: str, accepted: set[str]) -> bool:
    """Return whether ``auth_token`` is one of ``accepted``, in constant time.

    The token comes from the query string, so it is attacker-controlled. Each
    accepted token is compared with ``hmac.compare_digest`` and every one is
    compared, so the time spent does not depend on how much of a token matched.
    The comparison runs on UTF-8 bytes: ``compare_digest`` raises ``TypeError``
    for a ``str`` with non-ASCII characters, which would turn ``?token=%C3%A4`` into
    a server error instead of a refusal. Unencodable code points (lone
    surrogates) become ``?``, which never occurs in a hex token.
    """

    provided = auth_token.encode("utf-8", "replace")
    matched = False
    for candidate in accepted:
        matched |= hmac.compare_digest(provided, candidate.encode("utf-8"))
    return matched


# ---------------------------------- Links -----------------------------------


def panel_path(entry_id: str, device_id: str) -> str:
    """Return the path of the map panel for a device. It carries no token."""

    return (
        f"/{MAP_PANEL_URL_PATH}/{quote(entry_id, safe='')}/{quote(device_id, safe='')}"
    )


def device_page_url(entry_id: str, device_id: str) -> str:
    """Return the ``configuration_url`` of a device.

    With the ``homeassistant://`` scheme the frontend opens the path in the same
    tab and in the companion app, and no base URL has to be known.
    """

    return f"homeassistant:/{panel_path(entry_id, device_id)}"


def public_link_path(hass: HomeAssistant, link: map_links.MapLink) -> str | None:
    """Return the path that opens ``link`` without signing in.

    ``None`` if there is no secret to derive its token with.
    """

    secret = _map_secret(hass)
    if secret is None:
        return None
    device = quote(link.device_id, safe="")
    return f"{_MAP_LINK_PATHS[0]}{device}?token={_link_token(secret, link)}"


def map_device_id(device: Any, entry_ids: Collection[str]) -> str | None:
    """Return the device id the map view looks up for a registry device.

    ``None`` for a device that is not a tracker of ours. The serial number is
    the id the entity wrote. Without one it comes from the identifiers, less the
    namespace of whichever of our entries they carry: below Core 2026.8 a shared
    device can keep the identifier of another owner. One device has several
    identifiers in a set, whose order changes with every start, so the shortest
    is taken (the others add a subentry), and the link stays the same.
    """

    candidates: list[str] = []
    for identifier in getattr(device, "identifiers", None) or ():
        if identifier[0] != DOMAIN:
            continue
        value = str(identifier[1])
        if value == LEGACY_SERVICE_IDENTIFIER or value.startswith(
            SERVICE_DEVICE_IDENTIFIER_PREFIX
        ):
            return None
        prefix, separator, remainder = value.partition(":")
        candidates.append(remainder if separator and prefix in entry_ids else value)
    if not any(candidates):
        return None
    serial = getattr(device, "serial_number", None)
    if isinstance(serial, str) and serial:
        return serial
    return min(filter(None, candidates), key=lambda value: (len(value), value))


def is_map_link(url: object) -> bool:
    """Return whether ``url`` is a map link of this integration.

    Either the link to the panel or a tokenized one from an earlier version.
    """

    if not isinstance(url, str):
        return False
    try:
        parts = urlsplit(url)
    except ValueError:
        return False
    if parts.scheme == "homeassistant" and parts.netloc == MAP_PANEL_URL_PATH:
        return True
    return parts.path.startswith(_MAP_LINK_PATHS) and "token" in parse_qs(parts.query)


def resolve_public_access(hass: HomeAssistant, auth_token: str) -> PublicAccess | None:
    """Return what a token opens, or ``None`` if it is not valid.

    Every entry and every link is compared, also after a match, and the first match
    is returned once the loops are done. The time spent in this function therefore
    does not depend on what the token belongs to or whether it belongs to anything.
    Two things stay observable: the number of entries and links, and the work the
    caller does after a match. The caller checks whether the link opens the
    requested device and whether Map View is enabled, and refuses with the same
    response as for an invalid token. Those checks (and their debug log) run only
    for a valid token, so the timing of the refusal can tell the holder of a valid
    token that it is valid; it tells nothing to somebody guessing.
    """

    entries = {e.entry_id: e for e in hass.config_entries.async_entries(DOMAIN)}
    found: PublicAccess | None = None
    for entry in entries.values():
        matches = _token_matches(auth_token, _accepted_map_tokens(hass, entry))
        if matches and found is None:
            found = PublicAccess(entry, None)
    secret = _map_secret(hass)
    if secret is None:
        return None
    for link in map_links.active_links(hass):
        matches = _token_matches(auth_token, {_link_token(secret, link)})
        if matches and found is None and link.entry_id in entries:
            found = PublicAccess(entries[link.entry_id], link.device_id)
    return found
