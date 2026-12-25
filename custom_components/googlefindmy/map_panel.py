# custom_components/googlefindmy/map_panel.py
"""Registration of the Home Assistant panel that shows the map."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

from homeassistant.components import frontend, panel_custom
from homeassistant.components.http import StaticPathConfig
from homeassistant.core import HomeAssistant

from .const import INTEGRATION_VERSION, MAP_PANEL_URL_PATH
from .ha_typing import callback

if TYPE_CHECKING:
    from . import GoogleFindMyDomainData

_LOGGER = logging.getLogger(__name__)

_MODULE_URL = "/googlefindmy_static/googlefindmy-map-panel.js"
_MODULE_FILE = Path(__file__).parent / "frontend" / "googlefindmy-map-panel.js"
_WEBCOMPONENT = "googlefindmy-map-panel"


async def async_ensure_map_panel(
    hass: HomeAssistant, bucket: GoogleFindMyDomainData
) -> None:
    """Register the panel once for the domain; it has no sidebar entry.

    Two markers, because the two registrations live differently long: the panel
    is removed with the last entry, a static path stays until Home Assistant
    stops and must not be registered twice. Both are set before the first
    ``await``, since entries of a domain are set up concurrently, and taken back
    if the registration fails.

    A failure costs the map panel, not the setup of the trackers.
    """

    if "frontend" not in hass.config.components or bucket.get("panel_registered"):
        return
    bucket["panel_registered"] = True
    try:
        if not bucket.get("panel_static_registered"):
            bucket["panel_static_registered"] = True
            try:
                await hass.http.async_register_static_paths(
                    [StaticPathConfig(_MODULE_URL, str(_MODULE_FILE), False)]
                )
            except Exception:
                bucket["panel_static_registered"] = False
                raise
        await panel_custom.async_register_panel(
            hass,
            frontend_url_path=MAP_PANEL_URL_PATH,
            webcomponent_name=_WEBCOMPONENT,
            # The version keeps a browser from running the module of an earlier
            # release against the page of this one.
            module_url=f"{_MODULE_URL}?v={INTEGRATION_VERSION}",
            require_admin=False,
        )
    except Exception:  # noqa: BLE001 - the trackers work without the panel
        bucket["panel_registered"] = False
        _LOGGER.warning("The map panel could not be registered", exc_info=True)


@callback
def async_remove_map_panel(hass: HomeAssistant, bucket: GoogleFindMyDomainData) -> None:
    """Remove the panel (the last entry was unloaded)."""

    if bucket.pop("panel_registered", False):
        frontend.async_remove_panel(hass, MAP_PANEL_URL_PATH, warn_if_unknown=False)
