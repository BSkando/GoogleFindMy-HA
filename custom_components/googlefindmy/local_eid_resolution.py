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
from homeassistant.config_entries import ConfigEntryState
from homeassistant.helpers import config_validation as cv

from .const import (
    DEFAULT_LOCAL_EID_RESOLUTION_ENABLED,
    DOMAIN,
    OPT_LOCAL_EID_RESOLUTION_ENABLED,
)

if TYPE_CHECKING:
    from homeassistant.config_entries import ConfigEntry
    from homeassistant.core import HomeAssistant

_COUNTED_STATES = (ConfigEntryState.LOADED, ConfigEntryState.SETUP_IN_PROGRESS)
"""States in which an entry has a say; see ``_local_eid_resolution_active``."""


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


def _local_eid_resolution_active(hass: HomeAssistant) -> bool:
    """Return True when at least one counted entry has the option on.

    Resolver and BLE callback exist once per Home Assistant, so the options of
    all accounts decide together. Only ``LOADED`` and ``SETUP_IN_PROGRESS``
    count. An entry in ``SETUP_RETRY`` is never unloaded and would hold the
    resolver for good. An entry being unloaded must not count either: a reload
    stores the new option before its unload half runs, so reading it there
    would act on an option whose setup has not started.

    Without a counted entry nothing was switched off, so the answer is True.
    """
    manager = getattr(hass, "config_entries", None)
    if manager is None:
        return DEFAULT_LOCAL_EID_RESOLUTION_ENABLED
    counted = [
        entry
        for entry in manager.async_entries(DOMAIN)
        if getattr(entry, "state", None) in _COUNTED_STATES
    ]
    return not counted or any(
        _is_local_eid_resolution_enabled_for_entry(entry) for entry in counted
    )
