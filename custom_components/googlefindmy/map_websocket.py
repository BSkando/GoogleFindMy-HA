# custom_components/googlefindmy/map_websocket.py
"""WebSocket command that hands out the share link of a device map."""

from __future__ import annotations

from typing import Any

import voluptuous as vol
from homeassistant.components import websocket_api
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.network import get_url

from . import map_access
from .ha_typing import callback
from .map_view import find_map_entry, find_tracker


@websocket_api.require_admin  # type: ignore[untyped-decorator]
@websocket_api.websocket_command(  # type: ignore[untyped-decorator]
    {
        vol.Required("type"): "googlefindmy/map/public_link",
        vol.Required("entry_id"): str,
        vol.Required("device_id"): str,
    }
)
@callback
def _ws_public_link(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict[str, Any],
) -> None:
    """Return the link that opens the map without signing in.

    Administrators only: whoever holds the link sees the recent locations. The
    answer is the same error whether the entry or the device is unknown, Map
    View is off, or no token can be issued.

    ``url`` is ``None`` if Home Assistant knows no address of its own; the panel
    then completes ``path`` with the address it was opened under.
    """

    entry = find_map_entry(hass, msg["entry_id"])
    path = None
    if entry is not None and find_tracker(hass, entry, msg["device_id"])[0]:
        path = map_access.public_link_path(hass, entry, msg["device_id"])
    if path is None:
        connection.send_error(
            msg["id"], websocket_api.ERR_NOT_FOUND, "No map link for this device"
        )
        return
    try:
        base_url = get_url(
            hass, prefer_external=True, allow_cloud=True, allow_internal=True
        )
    except HomeAssistantError:  # NoURLAvailableError
        url = None
    else:
        url = f"{base_url.rstrip('/')}{path}"
    connection.send_result(msg["id"], {"path": path, "url": url})


@callback
def async_register_map_commands(hass: HomeAssistant) -> None:
    """Register the WebSocket commands of the map panel."""

    websocket_api.async_register_command(hass, _ws_public_link)
