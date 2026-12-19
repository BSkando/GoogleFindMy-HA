# custom_components/googlefindmy/local_eid_resolution.py
"""Decide whether Bluetooth advertisements are matched to trackers.

The matching needs the domain-wide EID resolver and one BLE callback. The
option ``local_eid_resolution_enabled`` is stored per config entry. This module
is the only place that reads it to decide something, so setup, restore, unload,
the actions and the diagnostics cannot disagree.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import voluptuous as vol
from homeassistant.helpers import config_validation as cv

from .const import (
    DEFAULT_LOCAL_EID_RESOLUTION_ENABLED,
    OPT_LOCAL_EID_RESOLUTION_ENABLED,
)

if TYPE_CHECKING:
    from homeassistant.config_entries import ConfigEntry


def _is_local_eid_resolution_enabled_for_entry(entry: ConfigEntry | None) -> bool:
    """Return the option of one entry: ``options``, then ``data``, then on.

    ``cv.boolean`` reads a stored string by its meaning (``bool("false")`` is
    true). A value it rejects counts as on: the feature keeps working, and a
    broken value cannot fail the setup of the entry.
    """
    options = getattr(entry, "options", None) or {}
    data = getattr(entry, "data", None) or {}
    raw = options.get(
        OPT_LOCAL_EID_RESOLUTION_ENABLED,
        data.get(
            OPT_LOCAL_EID_RESOLUTION_ENABLED, DEFAULT_LOCAL_EID_RESOLUTION_ENABLED
        ),
    )
    try:
        return bool(cv.boolean(raw))
    except vol.Invalid:
        return DEFAULT_LOCAL_EID_RESOLUTION_ENABLED
