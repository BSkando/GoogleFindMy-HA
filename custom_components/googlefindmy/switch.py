# custom_components/googlefindmy/switch.py
"""Switch entities for Google Find My tracker subentries.

One configuration switch per tracker: **Automatic location polling**, off by
default for every tracker. When it is off, the coordinator sends no automatic
location request for the tracker
(regular tick, cold start, requested refresh, ``force_poll_due``). A manual
locate (button, ``googlefindmy.locate_device``) stays possible, and the device
list is still fetched for the whole account.

Design notes
------------
* The state lives in the entry options: ``automatic_polling_enabled`` for
  trackers turned on, ``automatic_polling_disabled`` for trackers turned off.
  A tracker in neither list is off; an id in both is off. The coordinator owns
  reading and writing them. The entity holds no state of its
  own, so a restart needs no ``RestoreEntity``.
* Writing the options never reloads the entry: the options update listener
  only reloads on changed credentials.
* The entity logs nothing. The coordinator writes the INFO line
  ``AUTOMATIC_POLLING_CHANGE`` for every stored change, without the name.
* Turning the switch on shows a Home Assistant notification about the
  effect of the requests on the device; turning it off removes it. The
  coordinator's setter creates it, never the entity, a restart or the setup.
* Availability is not tied to presence: the switch stays usable while the
  tracker is absent from the latest Google list, as long as it is known in the
  subentry snapshot.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from homeassistant.components.switch import SwitchEntityDescription
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DOMAIN
from .entity import GoogleFindMyDeviceEntity
from .ha_typing import SwitchEntity, callback
from .tracker_config_entities import async_setup_tracker_config_entities

if TYPE_CHECKING:
    # Annotation only: a module-level binding would make this module one more
    # holder of the coordinator class (tests/test_guard_coordinator_identity.py).
    from .coordinator import GoogleFindMyCoordinator

_LOGGER = logging.getLogger(__name__)

# Toggling writes the entry options; serialize writes per platform.
PARALLEL_UPDATES = 1

_FEATURE = "switch"
AUTOMATIC_POLLING_KEY = "automatic_location_polling"

AUTOMATIC_POLLING_DESCRIPTION = SwitchEntityDescription(
    key=AUTOMATIC_POLLING_KEY,
    translation_key=AUTOMATIC_POLLING_KEY,
    entity_category=EntityCategory.CONFIG,
)


async def async_setup_entry(
    hass: HomeAssistant,
    config_entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
    *,
    config_subentry_id: str | None = None,
) -> None:
    """Set up the per-tracker automatic polling switches."""
    await async_setup_tracker_config_entities(
        hass,
        config_entry,
        async_add_entities,
        config_subentry_id=config_subentry_id,
        feature=_FEATURE,
        unique_id_suffix=AUTOMATIC_POLLING_KEY,
        entity_factory=GoogleFindMyAutomaticPollingSwitch,
        register_recovery=lambda manager: manager.register_switch_platform,
        logger=_LOGGER,
        log_owner="Switch setup",
    )


class GoogleFindMyAutomaticPollingSwitch(GoogleFindMyDeviceEntity, SwitchEntity):
    """Turn automatic location requests for one tracker on or off."""

    entity_description = AUTOMATIC_POLLING_DESCRIPTION
    _attr_entity_registry_enabled_default = True
    _attr_has_entity_name = True
    _attr_should_poll = False

    def __init__(
        self,
        coordinator: GoogleFindMyCoordinator,
        device: dict[str, Any],
        fallback_label: str | None,
        *,
        subentry_key: str,
        subentry_identifier: str,
    ) -> None:
        super().__init__(
            coordinator,
            device,
            subentry_key=subentry_key,
            subentry_identifier=subentry_identifier,
            fallback_label=fallback_label,
        )
        self._attr_unique_id = self.build_unique_id(
            DOMAIN,
            self.entry_id,
            subentry_identifier,
            self.device_id,
            AUTOMATIC_POLLING_KEY,
            separator="_",
        )

    @property
    def available(self) -> bool:
        """Available while the tracker is known, present or not."""
        return self.coordinator_has_device()

    @property
    def is_on(self) -> bool:
        """Return True while automatic location requests are enabled."""
        return bool(self.coordinator.is_automatic_polling_enabled(self.device_id))

    async def async_turn_on(self, **kwargs: Any) -> None:
        """Enable automatic location requests for the tracker."""
        self.coordinator.async_set_automatic_polling(self.device_id, True)
        self.async_write_ha_state()

    async def async_turn_off(self, **kwargs: Any) -> None:
        """Disable automatic location requests for the tracker."""
        self.coordinator.async_set_automatic_polling(self.device_id, False)
        self.async_write_ha_state()

    @callback
    def _handle_coordinator_update(self) -> None:
        """Refresh device metadata and propagate state updates."""
        self.refresh_device_label_from_coordinator(log_prefix="AutomaticPolling")
        self.async_write_ha_state()
