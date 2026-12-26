# custom_components/googlefindmy/map_links.py
"""The public links to the map: one record per link, in a store of its own.

An administrator creates a public link for one device, with a name and usually an
expiry. The record is what makes the link valid: deleting it revokes the link.

The store holds no token. ``map_access.py`` derives the token of a link from its
random id and the installation secret when it is needed, so this file alone opens
no map, and an administrator can still copy the same link again.

Links are data, not settings. They are not kept in the options of the config
entry, where every change would count as a new configuration.
"""

from __future__ import annotations

import asyncio
import logging
import re
import secrets
import time
import unicodedata
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from typing import Any

from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.storage import Store

from .const import DOMAIN

_LOGGER = logging.getLogger(__name__)

MAP_LINK_STORE_NAME = "googlefindmy_map_links"
_STORE_VERSION = 1
_STATE_KEY = "map_links"
_LINK_ID_RE = re.compile(r"[0-9a-f]{32}")
NAME_MAX_LENGTH = 64
_DAY_SECONDS = 24 * 60 * 60

# Characters that end a line or do not print, and those that turn the direction
# of the text around them, which could make one name look like another.
_BLANK_CATEGORIES = frozenset({"Cc", "Cs", "Zl", "Zp"})
_DIRECTION_CONTROLS = dict.fromkeys([*range(0x202A, 0x202F), *range(0x2066, 0x206A)])

_STORE_ERRORS = (
    HomeAssistantError,
    OSError,
    # Valid JSON that is not a store envelope.
    KeyError,
    TypeError,
    # Another store version that Home Assistant asks us to migrate.
    NotImplementedError,
)


@dataclass(frozen=True, slots=True)
class MapLink:
    """One public link. ``expires_at`` is ``None`` if only revoking ends it."""

    link_id: str
    entry_id: str
    device_id: str
    name: str
    created_at: int
    expires_at: int | None


@dataclass(slots=True)
class MapLinksState:
    """Installation-wide state in ``hass.data[DOMAIN]``.

    ``unsaved`` holds links that are revoked but may still be on disk because the
    write failed. They open nothing; the next successful write settles them.

    There is one ``store`` for all writes. While Home Assistant stops, a store only
    notes what to write at the very end; of several stores, any could write last
    and bring a revoked link back.
    """

    store: Store[dict[str, Any]]
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    loaded: bool = False
    secret_id: str = ""
    links: dict[str, MapLink] = field(default_factory=dict, repr=False)
    unsaved: dict[str, MapLink] = field(default_factory=dict, repr=False)


def _store(hass: HomeAssistant) -> Store[dict[str, Any]]:
    return Store(hass, _STORE_VERSION, MAP_LINK_STORE_NAME, private=True)


def _state(hass: HomeAssistant) -> MapLinksState | None:
    state = hass.data.get(DOMAIN, {}).get(_STATE_KEY)
    return state if isinstance(state, MapLinksState) else None


def _is_expired(link: MapLink, now: float) -> bool:
    return link.expires_at is not None and link.expires_at <= now


# ---------------------------------- Reading ----------------------------------


def _is_time(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _parse_link(raw: object) -> MapLink | None:
    """Return the record, or ``None`` if anything about it is unexpected."""

    if not isinstance(raw, Mapping) or set(raw) != set(MapLink.__slots__):
        return None
    texts = (raw["link_id"], raw["entry_id"], raw["device_id"], raw["name"])
    if (
        not all(isinstance(text, str) and text for text in texts)
        or not _LINK_ID_RE.fullmatch(raw["link_id"])
        or not _is_time(raw["created_at"])
        or not (raw["expires_at"] is None or _is_time(raw["expires_at"]))
    ):
        return None
    return MapLink(**raw)


def _parse_store(stored: object) -> tuple[str, list[MapLink]] | None:
    """Return the fingerprint and the records, or ``None`` if unusable."""

    if not isinstance(stored, Mapping):
        return None
    secret_id, raw_links = stored.get("secret_id"), stored.get("links")
    if not isinstance(secret_id, str) or not isinstance(raw_links, list):
        return None
    links = [link for raw in raw_links if (link := _parse_link(raw)) is not None]
    return (secret_id, links) if len(links) == len(raw_links) else None


async def async_load_links(hass: HomeAssistant, secret_id: str) -> None:
    """Load the public links once per installation.

    ``secret_id`` is a fingerprint of the installation secret. If the file names
    another one, the addresses handed out for its records are dead, so the records
    are dropped instead of being listed as if they still worked.

    A store that cannot be read, or that holds something else, is never
    overwritten. Until a later setup can read it, no public link works and none can
    be created. A file with broken JSON is the exception, and not one made here:
    Home Assistant moves it aside and reports an empty store.
    """

    state: MapLinksState = hass.data.setdefault(DOMAIN, {}).setdefault(
        _STATE_KEY, MapLinksState(_store(hass))
    )
    async with state.lock:
        if state.loaded:
            return
        try:
            stored = await state.store.async_load()
        except _STORE_ERRORS as err:
            _LOGGER.error(
                "The store of the public map links could not be read (%s); these "
                "links are refused until the integration is reloaded successfully",
                type(err).__name__,
            )
            return
        links: list[MapLink] = []
        if stored is not None:
            parsed = _parse_store(stored)
            if parsed is None:
                _LOGGER.error(
                    "The store of the public map links has unexpected content and "
                    "is left as it is; these links are refused. Delete .storage/%s "
                    "while Home Assistant is stopped to start over without links",
                    MAP_LINK_STORE_NAME,
                )
                return
            stored_secret_id, links = parsed
            if stored_secret_id != secret_id:
                _LOGGER.warning(
                    "The public map links belong to another map access store and no "
                    "longer work; they are removed from the list"
                )
                links = []
        # An entry can be removed while this integration is not loaded.
        known = {entry.entry_id for entry in hass.config_entries.async_entries(DOMAIN)}
        now = time.time()
        state.links = {
            link.link_id: link
            for link in links
            if link.entry_id in known and not _is_expired(link, now)
        }
        state.secret_id = secret_id
        state.loaded = True


def links_available(hass: HomeAssistant) -> bool:
    """Return whether the store was read, so that its links can be relied on."""

    state = _state(hass)
    return state is not None and state.loaded


def active_links(hass: HomeAssistant) -> list[MapLink]:
    """Return the links that are valid now."""

    state = _state(hass)
    if state is None:
        return []
    now = time.time()
    return [link for link in state.links.values() if not _is_expired(link, now)]


def unsaved_links(hass: HomeAssistant) -> list[MapLink]:
    """Return the links that are revoked, but whose record may still be on disk."""

    state = _state(hass)
    return [] if state is None else list(state.unsaved.values())


# ---------------------------------- Writing ----------------------------------


async def _async_save(state: MapLinksState, links: list[MapLink]) -> bool:
    """Write ``links`` and return whether they are on disk; needs the lock.

    The store logs a failed write instead of raising, so the file is read back and
    its content compared. Otherwise a revoked link would return with the next start.
    Only while Home Assistant stops is there nothing to read back yet: the store then
    answers with what it is going to write at the very end.
    """

    payload = {
        "secret_id": state.secret_id,
        "links": [asdict(link) for link in links],
    }
    try:
        await state.store.async_save(payload)
        saved = await state.store.async_load() == payload
    except _STORE_ERRORS:
        saved = False
    if not saved:
        _LOGGER.error("The public map links could not be saved")
        return False
    # A link revoked while the file was being written is still in it.
    written = {link.link_id for link in links}
    state.unsaved = {
        link_id: link for link_id, link in state.unsaved.items() if link_id in written
    }
    return True


def clean_name(name: str) -> str | None:
    """Return the name as one printable line, or ``None`` if it is not usable.

    A name needs a character one can see. Invisible ones stay otherwise: some
    emoji and scripts are joined with them.
    """

    printable = "".join(
        " " if unicodedata.category(char) in _BLANK_CATEGORIES else char
        for char in name.translate(_DIRECTION_CONTROLS)
    )
    cleaned = " ".join(printable.split())
    if not any(unicodedata.category(char) not in {"Cf", "Zs"} for char in cleaned):
        return None
    return cleaned if len(cleaned) <= NAME_MAX_LENGTH else None


async def async_create_link(
    hass: HomeAssistant,
    entry_id: str,
    device_id: str,
    name: str,
    days: int | None,
) -> MapLink | None:
    """Create a link that is valid for ``days``; ``None``: until it is revoked.

    Returns ``None``, and creates nothing, if the link cannot be saved: it would be
    handed out and stop working at the next start.
    """

    state = _state(hass)
    if state is None:
        return None
    async with state.lock:
        if not state.loaded:
            return None
        now = int(time.time())
        link = MapLink(
            link_id=secrets.token_hex(16),
            entry_id=entry_id,
            device_id=device_id,
            name=name,
            created_at=now,
            expires_at=None if days is None else now + days * _DAY_SECONDS,
        )
        if not await _async_save(state, [*active_links(hass), link]):
            return None
        state.links[link.link_id] = link
        return link


async def async_revoke_links(
    hass: HomeAssistant, *, entry_id: str | None = None, link_id: str | None = None
) -> tuple[int, bool]:
    """Revoke one link, the links of one entry, or without a filter all links.

    Returns how many links this concerned and whether the change is on disk. The
    links stop working before the first ``await``, also if the write fails. Calling
    this again for a link in ``unsaved_links`` repeats the write. If the store could
    not be read, no link works, but none could be deleted either.

    A link that is just being created counts as well: it is in memory only after its
    write, so the links are selected again once that write is over.
    """

    state = _state(hass)
    if state is None or not state.loaded:
        return 0, False

    def _concerned(link: MapLink) -> bool:
        return entry_id in (None, link.entry_id) and link_id in (None, link.link_id)

    def _refuse() -> dict[str, MapLink]:
        revoked = {key: link for key, link in state.links.items() if _concerned(link)}
        for key in revoked:
            del state.links[key]
        state.unsaved.update(revoked)
        return {key: link for key, link in state.unsaved.items() if _concerned(link)}

    concerned = _refuse()
    async with state.lock:
        concerned |= _refuse()
        if not concerned:
            return 0, True
        if not state.loaded:
            # The store was removed in the meantime. If deleting the file failed,
            # its records still name no entry that a later start would know.
            return len(concerned), True
        return len(concerned), await _async_save(state, active_links(hass))


async def async_remove_links_store(hass: HomeAssistant) -> None:
    """Forget the links in memory and on disk (the last entry was removed).

    The state stays in ``hass.data`` as not loaded, so that whatever waits for its
    lock finds out and does not write the file again.
    """

    state: MapLinksState = hass.data.setdefault(DOMAIN, {}).setdefault(
        _STATE_KEY, MapLinksState(_store(hass))
    )

    async with state.lock:
        state.loaded = False
        state.links.clear()
        state.unsaved.clear()
        try:
            await state.store.async_remove()
        except OSError as err:
            _LOGGER.warning(
                "The store of the public map links could not be deleted: %s",
                type(err).__name__,
            )
