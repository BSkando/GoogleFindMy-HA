# tests/test_config_flow_hub_entry.py
"""Tests for the empty subentry mapping and the visibility hub picker."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Protocol

import pytest
from homeassistant.core import HomeAssistant

from custom_components.googlefindmy import config_flow
from custom_components.googlefindmy.const import (
    SUBENTRY_TYPE_HUB,
    SUBENTRY_TYPE_SERVICE,
    SUBENTRY_TYPE_TRACKER,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.config_flow import (
    ConfigEntriesDomainUniqueIdLookupMixin,
    attach_config_entries_flow_manager,
)


class _SubentrySupportToggle(Protocol):
    """Protocol covering the shared fixture interface for subentry toggles."""

    def as_modern(self) -> object | None:
        """Restore native subentry support."""

    def as_legacy(self) -> type[object]:
        """Simulate legacy cores lacking subentry support."""


@pytest.mark.parametrize(
    "simulate_legacy_core",
    [False, True],
)
def test_supported_subentry_types_returns_empty_to_hide_ui(
    subentry_support: _SubentrySupportToggle,
    simulate_legacy_core: bool,
) -> None:
    """Subentry mapping must be empty to hide manual add buttons in HA UI."""

    if simulate_legacy_core:
        subentry_support.as_legacy()
    else:
        subentry_support.as_modern()

    mapping = config_flow.ConfigFlow.async_get_supported_subentry_types(  # type: ignore[arg-type]
        SimpleNamespace()
    )

    # Must return empty dict to hide "Add hub feature group" and
    # "Add service feature group" buttons. Subentries are provisioned
    # programmatically by the coordinator, not manually by users.
    assert mapping == {}
    assert SUBENTRY_TYPE_HUB not in mapping
    assert SUBENTRY_TYPE_SERVICE not in mapping
    assert SUBENTRY_TYPE_TRACKER not in mapping


@pytest.mark.asyncio
async def test_visibility_hub_selection_filters_ignored_entries() -> None:
    """The hub picker offers every entry except the ignored one.

    This pins the filter itself, not the way the module constant is resolved.
    Under an ordinary run the production module binds the *package attribute*
    ``homeassistant.config_entries``, which is the installed module rather than
    the ``sys.modules`` stub this suite installs, so ``SOURCE_IGNORE`` is
    present and the ``getattr`` default there never fires; turning the default
    back into a direct attribute access leaves this test green. The step had no
    test at all before, which is how a filter over ``SOURCE_*`` names stayed
    unexercised.
    """

    primary = make_config_entry(entry_id="hub-1", title="Primary", source="user")
    secondary = make_config_entry(entry_id="hub-2", title="Secondary", source="user")
    ignored = make_config_entry(entry_id="hub-3", title="Ignored", source="ignore")

    class _ConfigEntries(ConfigEntriesDomainUniqueIdLookupMixin):
        def __init__(self) -> None:
            attach_config_entries_flow_manager(self)

        def async_entries(self, domain: str) -> list[SimpleNamespace]:
            assert domain == config_flow.DOMAIN
            return [primary, secondary, ignored]

    hass = HomeAssistant()
    hass.config_entries = _ConfigEntries()  # type: ignore[attr-defined]

    flow = config_flow.ConfigFlow()
    flow.hass = hass  # type: ignore[assignment]
    flow.context = {}

    result = await flow.async_step_select_hub_for_visibility()

    assert result["step_id"] == "select_hub_for_visibility"
    marker = next(iter(result["data_schema"].schema))
    choices = result["data_schema"].schema[marker].container
    assert set(choices) == {"hub-1", "hub-2"}, (
        "The ignored entry must not be offered as a visibility hub"
    )
