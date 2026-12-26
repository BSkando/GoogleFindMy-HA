# custom_components/googlefindmy/map_websocket.py
"""WebSocket commands of the share dialog in the map panel.

``share_info`` answers every signed-in user who may see the device. The commands
under ``links`` manage the public links and are for administrators only: whoever
holds such a link sees where the device was without signing in.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import voluptuous as vol
from homeassistant.auth.permissions.const import POLICY_READ
from homeassistant.components import websocket_api
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.network import get_url

from . import map_access, map_links
from .const import DOMAIN
from .ha_typing import callback
from .map_i18n import is_rtl, resolve_locale, resolve_share_labels
from .map_view import find_map_entry, find_tracker

# How long a new link can be valid, in days; ``None``: until it is revoked.
LINK_DAYS = (1, 7, 30)

_ERR_NOT_SAVED = "not_saved"
_ERR_UNAVAILABLE = "unavailable"


@dataclass(frozen=True, slots=True)
class _Tracker:
    """A device with a map, under the one id its links are stored with."""

    entry: ConfigEntry
    entity_id: str
    device_id: str
    name: str | None


def _resolve_tracker(
    hass: HomeAssistant, entry_id: str, device_id: str
) -> _Tracker | None:
    """Return the tracker an address names, or ``None`` if there is no map for it.

    ``find_tracker`` accepts several spellings of a device id, and a public link is
    compared exactly. So the id is taken from the device registry, as it is for the
    link on the device page, and has to lead back to the same tracker.
    """

    entry = find_map_entry(hass, entry_id)
    if entry is None:
        return None
    entity_id, entity = find_tracker(hass, entry, device_id)
    if entity_id is None or entity is None or entity.device_id is None:
        return None
    device = dr.async_get(hass).async_get(entity.device_id)
    if device is None:
        return None
    entry_ids = {other.entry_id for other in hass.config_entries.async_entries(DOMAIN)}
    own_id = map_access.map_device_id(device, entry_ids)
    if own_id is None or find_tracker(hass, entry, own_id)[0] != entity_id:
        return None
    return _Tracker(entry, entity_id, own_id, device.name_by_user or device.name)


def _send_not_found(
    connection: websocket_api.ActiveConnection, msg: dict[str, Any]
) -> None:
    connection.send_error(msg["id"], websocket_api.ERR_NOT_FOUND, "Not found")


def _base_url(hass: HomeAssistant) -> str | None:
    """Return the address to put before the path of a public link.

    ``None`` if Home Assistant knows no address of its own; the panel then uses
    the address it was opened under.
    """

    try:
        url = get_url(hass, prefer_external=True, allow_cloud=True, allow_internal=True)
    except HomeAssistantError:  # NoURLAvailableError
        return None
    return str(url).rstrip("/")


@websocket_api.websocket_command(  # type: ignore[untyped-decorator]
    {
        vol.Required("type"): "googlefindmy/map/share_info",
        vol.Required("entry_id"): str,
        vol.Required("device_id"): str,
        vol.Optional("language"): vol.Any(str, None),
    }
)
@callback
def _ws_share_info(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict[str, Any],
) -> None:
    """Return what the share dialog shows for a device.

    The answer is the same error whether the entry or the device is unknown, Map
    View is off, or the user may not see the device.
    """

    tracker = _resolve_tracker(hass, msg["entry_id"], msg["device_id"])
    user = connection.user
    if tracker is None or not user.permissions.check_entity(
        tracker.entity_id, POLICY_READ
    ):
        _send_not_found(connection, msg)
        return
    # The server knows only its own language, the panel that of the user.
    locale = resolve_locale(msg.get("language") or hass.config.language)
    connection.send_result(
        msg["id"],
        {
            "labels": resolve_share_labels(locale),
            "language": locale,
            "rtl": is_rtl(locale),
            "entry_id": tracker.entry.entry_id,
            "device_id": tracker.device_id,
            "device_name": tracker.name,
            "dashboard_path": map_access.panel_path(
                tracker.entry.entry_id, tracker.device_id
            ),
            "can_manage": user.is_admin,
        },
    )


def _link_payload(
    hass: HomeAssistant, link: map_links.MapLink, *, revoked: bool = False
) -> dict[str, Any]:
    """Return a link for the list; a revoked one without its address."""

    entry = hass.config_entries.async_get_entry(link.entry_id)
    tracker = _resolve_tracker(hass, link.entry_id, link.device_id)
    return {
        "link_id": link.link_id,
        "entry_id": link.entry_id,
        "account": entry.title if entry is not None else None,
        "device_id": link.device_id,
        "device_name": tracker.name if tracker is not None else None,
        "name": link.name,
        "created_at": link.created_at,
        "expires_at": link.expires_at,
        "path": None if revoked else map_access.public_link_path(hass, link),
        "revoked": revoked,
    }


@websocket_api.require_admin  # type: ignore[untyped-decorator]
@websocket_api.websocket_command(  # type: ignore[untyped-decorator]
    {vol.Required("type"): "googlefindmy/map/links/list"}
)
@callback
def _ws_links_list(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict[str, Any],
) -> None:
    """Return every public link, with its address, and the accounts with older links.

    The addresses are part of the list because a browser allows copying only right
    after the click, not after another answer of the server. ``now`` is the clock
    the expiry is measured with. ``revoked`` marks a link that is refused already
    but could not be deleted from the disk yet.
    """

    links = [_link_payload(hass, link) for link in map_links.active_links(hass)]
    links += [
        _link_payload(hass, link, revoked=True)
        for link in map_links.unsaved_links(hass)
    ]
    connection.send_result(
        msg["id"],
        {
            "available": map_links.links_available(hass),
            "now": int(time.time()),
            "base_url": _base_url(hass),
            "links": links,
            "older": [
                {
                    "entry_id": entry.entry_id,
                    "account": entry.title,
                    "expires": map_access.older_links_expire(entry),
                }
                for entry in hass.config_entries.async_entries(DOMAIN)
                if map_access.has_older_links(entry)
            ],
        },
    )


@websocket_api.require_admin  # type: ignore[untyped-decorator]
@websocket_api.websocket_command(  # type: ignore[untyped-decorator]
    {
        vol.Required("type"): "googlefindmy/map/links/create",
        vol.Required("entry_id"): str,
        vol.Required("device_id"): str,
        vol.Required("name"): str,
        vol.Required("days"): vol.Any(None, vol.All(int, vol.In(LINK_DAYS))),
    }
)
@websocket_api.async_response  # type: ignore[untyped-decorator]
async def _ws_links_create(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict[str, Any],
) -> None:
    """Create a public link for one device."""

    tracker = _resolve_tracker(hass, msg["entry_id"], msg["device_id"])
    if tracker is None:
        _send_not_found(connection, msg)
        return
    name = map_links.clean_name(msg["name"])
    if name is None:
        connection.send_error(
            msg["id"], websocket_api.ERR_INVALID_FORMAT, "The name is not usable"
        )
        return
    if not map_links.links_available(hass):
        connection.send_error(
            msg["id"], _ERR_UNAVAILABLE, "The public links are not available"
        )
        return
    link = await map_links.async_create_link(
        hass, tracker.entry.entry_id, tracker.device_id, name, msg["days"]
    )
    if link is None:
        connection.send_error(msg["id"], _ERR_NOT_SAVED, "The link was not saved")
        return
    connection.send_result(msg["id"], {"link_id": link.link_id})


@websocket_api.require_admin  # type: ignore[untyped-decorator]
@websocket_api.websocket_command(  # type: ignore[untyped-decorator]
    {
        vol.Required("type"): "googlefindmy/map/links/revoke",
        vol.Required("link_id"): str,
    }
)
@websocket_api.async_response  # type: ignore[untyped-decorator]
async def _ws_links_revoke(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict[str, Any],
) -> None:
    """Revoke one link. With ``saved`` false it is refused, but not deleted yet."""

    count, saved = await map_links.async_revoke_links(hass, link_id=msg["link_id"])
    if not count:
        _send_not_found(connection, msg)
        return
    connection.send_result(msg["id"], {"saved": saved})


@websocket_api.require_admin  # type: ignore[untyped-decorator]
@websocket_api.websocket_command(  # type: ignore[untyped-decorator]
    {
        vol.Required("type"): "googlefindmy/map/links/revoke_older",
        vol.Required("entry_id"): str,
    }
)
@callback
def _ws_links_revoke_older(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict[str, Any],
) -> None:
    """Revoke the older links of one account."""

    entry = find_map_entry(hass, msg["entry_id"])
    if entry is None or not map_access.has_older_links(entry):
        _send_not_found(connection, msg)
        return
    map_access.async_revoke_older_links(hass, entry)
    connection.send_result(msg["id"], {"saved": True})


@websocket_api.require_admin  # type: ignore[untyped-decorator]
@websocket_api.websocket_command(  # type: ignore[untyped-decorator]
    {vol.Required("type"): "googlefindmy/map/links/revoke_all"}
)
@websocket_api.async_response  # type: ignore[untyped-decorator]
async def _ws_links_revoke_all(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict[str, Any],
) -> None:
    """Revoke every public link of every account, the older ones included."""

    for entry in hass.config_entries.async_entries(DOMAIN):
        map_access.async_revoke_older_links(hass, entry)
    _count, saved = await map_links.async_revoke_links(hass)
    connection.send_result(msg["id"], {"saved": saved})


@callback
def async_register_map_commands(hass: HomeAssistant) -> None:
    """Register the WebSocket commands of the map panel."""

    for command in (
        _ws_share_info,
        _ws_links_list,
        _ws_links_create,
        _ws_links_revoke,
        _ws_links_revoke_older,
        _ws_links_revoke_all,
    ):
        websocket_api.async_register_command(hass, command)
