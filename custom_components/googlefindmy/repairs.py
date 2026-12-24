# custom_components/googlefindmy/repairs.py
"""Repair flows for the Google Find My Device integration."""

from __future__ import annotations

import logging
from typing import Any

import voluptuous as vol
from homeassistant.components.repairs import ConfirmRepairFlow, RepairsFlow
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResult
from homeassistant.helpers import issue_registry as ir

from ._reauth_reason import ReauthReasonCode
from .clock_auto_search import (
    CANCEL_NOTHING_RUNNING,
    CANCEL_STOPPED,
    RETRY_NOT_LOADED,
    RETRY_REQUESTED,
    RETRY_SWITCHED_OFF,
    BeaconClockAutoSearch,
    beacon_clock_not_found_issue_id,
    delete_clock_issue,
    device_label,
)
from .const import (
    DATA_CLOCK_AUTO_SEARCH,
    DOMAIN,
    ISSUE_AUTOMATIC_POLLING_DEFAULT_OFF_KEY,
    ISSUE_BEACON_CLOCK_NOT_FOUND_KEY,
    ISSUE_ORPHANED_TOKEN_FILES_KEY,
)
from .coordinator import GoogleFindMyCoordinator
from .local_eid_resolution import _local_eid_resolution_active
from .orphaned_token_files import (
    OrphanScan,
    async_delete,
    async_refresh_issue,
    async_scan,
)

_LOGGER = logging.getLogger(__name__)

# The results of ``async_request_retry`` that keep the issue, by abort reason;
# any other result means nothing is left to repair.
_RETRY_ABORT_REASONS: dict[str, str] = {
    RETRY_REQUESTED: "search_requested",
    RETRY_NOT_LOADED: "integration_not_loaded",
    RETRY_SWITCHED_OFF: "automatic_search_off",
}

# The results of ``async_cancel_request`` that keep the issue, by abort reason.
_CANCEL_ABORT_REASONS: dict[str, str] = {
    CANCEL_STOPPED: "search_stopped",
    CANCEL_NOTHING_RUNNING: "search_not_running",
    RETRY_NOT_LOADED: "integration_not_loaded",
    RETRY_SWITCHED_OFF: "automatic_search_off",
}


class FcmReauthRepairFlow(RepairsFlow):  # type: ignore[misc]
    """Guide the user from the fixable ``fcm_reauth_required`` issue into reauth.

    The issue is raised at the FCM supervisor's terminal give-up points
    (404/401 endpoint exhaustion and the registration backoff). Confirming the
    repair starts Home Assistant's existing config-entry reauth flow, which
    renews credentials while preserving the device identity.
    """

    def __init__(self, entry_id: str | None) -> None:
        """Store the config entry id forwarded via the issue ``data`` payload."""
        self._entry_id = entry_id

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Entry point: show the confirmation step."""
        return await self.async_step_confirm()

    async def async_step_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Confirm the repair, launch reauth, and keep the issue open.

        Confirming only *launches* the config-entry reauth flow; the stored
        credentials are not renewed yet at this point. Returning
        ``async_create_entry`` would make Home Assistant's repairs manager
        delete the issue immediately -- only a non-``ABORT`` result triggers the
        delete (see ``homeassistant.components.repairs.issue_handler``). That is
        unsafe in the *normal* case: the supervisor reaches this repair at its
        *terminal* give-up points, and the 401/404 exhaustion paths ``break``
        out of the loop, so the supervisor will not re-raise the issue on its
        own. If the user then cancels or fails the reauth flow, both this issue
        and the core ``config_entry_reauth`` issue (removed by
        ``async_flow_removed``) would vanish, stranding the account with no
        guidance.

        Returning ``async_abort`` keeps the issue. Its real resolution is owned
        by the supervisor's success path, which deletes
        ``fcm_reauth_required_{entry_id}`` on the next successful FCM
        (re-)registration once reauth has renewed credentials and reloaded the
        entry (see ``Auth/fcm_receiver_ha.py``).

        The keep-open contract only holds while a supervisor can still run for
        this entry. When the repair is *stale* -- the entry id is missing, or
        the config entry has already been removed -- no supervisor exists to
        ever clear this entry-scoped issue, and reauth can never start. In that
        case ``_async_start_reauth`` reports failure and we deliberately return
        ``async_create_entry`` so the repairs manager dismisses the orphaned
        issue instead of leaving an unfixable repair pinned in the UI.
        """
        if user_input is not None:
            if self._async_start_reauth():
                return self.async_abort(reason="reauth_started")
            return self.async_create_entry(data={})

        return self.async_show_form(step_id="confirm", data_schema=vol.Schema({}))

    def _async_start_reauth(self) -> bool:
        """Start the config-entry reauth flow, defensively.

        ``ConfigEntry.async_start_reauth`` is a synchronous ``@callback`` that
        returns ``None``: it schedules the reauth flow itself, or no-ops when a
        reauth/reconfigure flow is already active for the entry (idempotent).
        It must therefore be called without ``await`` -- awaiting its ``None``
        result would raise ``TypeError`` on every confirmation, which the broad
        guard below would then swallow while the issue is still dismissed.

        ``entry_id`` is used solely as a config-entry registry lookup key; it is
        never interpreted as a path or executable input.

        Returns ``True`` when the fixable issue must stay open: either reauth
        was launched, or it failed transiently for an entry that still exists
        (the user can retry and the supervisor success path can still clear the
        issue). Returns ``False`` when the repair is *stale* -- a missing entry
        id or an already removed config entry -- so the caller dismisses the now
        unfixable issue instead of pinning it open forever.
        """
        if not self._entry_id:
            _LOGGER.warning(
                "fcm_reauth_required repair confirmed without an entry_id; "
                "dismissing stale issue"
            )
            return False

        entry = self.hass.config_entries.async_get_entry(self._entry_id)
        if entry is None:
            _LOGGER.warning(
                "fcm_reauth_required repair confirmed but config entry %s is "
                "gone; dismissing stale issue",
                self._entry_id,
            )
            return False

        # FIX 3: direct reauth site. NOTE (SA-11): the plan's AE-5 assumed a
        # coordinator ``self`` is available here, but this method lives on the
        # ``FcmReauthRepairFlow`` (a RepairsFlow), not on the coordinator. The
        # coordinator is reachable only via ``entry.runtime_data`` and only when
        # the entry is loaded, so record defensively and never let a missing
        # coordinator break the repair UI.
        #
        # RUNTIME_DATA DUALITY (mirrors the ``isinstance`` handling in
        # ``__init__.py``): in the normal case ``runtime_data`` is a wrapper
        # whose ``.coordinator`` attribute holds the coordinator, but on the
        # legacy sub-entry path ``runtime_data`` *is* a bare
        # ``GoogleFindMyCoordinator``. Resolve both shapes so the reauth reason
        # is never silently dropped on legacy sub-entries.
        rd = getattr(entry, "runtime_data", None)
        coordinator = (
            rd
            if isinstance(rd, GoogleFindMyCoordinator)
            else getattr(rd, "coordinator", None)
        )
        recorder = getattr(coordinator, "record_reauth_reason", None)
        if callable(recorder):
            recorder(
                ReauthReasonCode.FCM_AUTH_FATAL,
                origin="repairs.py:_async_start_reauth",
            )

        try:
            entry.async_start_reauth(self.hass)
        except Exception as err:  # noqa: BLE001 - defensive: keep the repair UI robust
            _LOGGER.error(
                "Failed to start reauth flow from repair for entry %s: %s",
                self._entry_id,
                err,
            )
            # The entry still exists, so the issue is not stale: keep it open so
            # the user can retry and the supervisor can still resolve it.
            return True

        return True


class BeaconClockSearchRepairFlow(RepairsFlow):  # type: ignore[misc]
    """Request or stop the full beacon clock search from ``beacon_clock_not_found``.

    The issue is raised when an automatic search found no clock for a
    device (``clock_auto_search.py``): after the short search as a request to
    place the tracker next to a scanner, after the full one as a finding.
    Confirming requests exactly one full search; it starts when an
    advertisement that matched no device is heard close by and no other
    search runs. While that search waits or runs, the flow offers to stop
    it instead. While no account has local Bluetooth resolution on, no
    search exists: the flow says so and deletes the issue, which the
    automatic search raises again once resolution is back.
    """

    def __init__(self, device_id: str | None) -> None:
        """Store the device registry id forwarded via the issue ``data``."""
        self._device_id = device_id

    def _manager(self) -> BeaconClockAutoSearch | None:
        """Return the automatic search, ``None`` while it is not loaded."""
        manager = (self.hass.data.get(DOMAIN) or {}).get(DATA_CLOCK_AUTO_SEARCH)
        return manager if isinstance(manager, BeaconClockAutoSearch) else None

    def _abort(self, reason: str) -> FlowResult:
        """Abort the flow; name the switch when no search exists because of it.

        Without the automatic search and with local Bluetooth resolution off
        for every loaded account, nothing can search: the issue goes (the
        stored event stays) and the flow names the option. That happens
        when the last account with it on is disabled or deleted while
        another one stays loaded, or while this dialog was open.
        """
        if (
            reason == "integration_not_loaded"
            and self._manager() is None
            and not _local_eid_resolution_active(self.hass)
        ):
            if self._device_id:
                delete_clock_issue(self.hass, self._device_id)
            reason = "local_resolution_off"
        return self.async_abort(reason=reason)

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Entry point: the stop step while a requested search waits or runs."""
        manager = self._manager()
        if manager is None and not _local_eid_resolution_active(self.hass):
            return self._abort("integration_not_loaded")
        if manager is not None and self._device_id:
            event = manager.event_for(self._device_id)
            if event is not None and event.retry:
                return await self.async_step_stop()
        return await self.async_step_confirm()

    async def async_step_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Confirm, request the search, and keep the issue open.

        Requesting a search does not find the clock yet, so the flow ends
        with ``async_abort``: only a non-abort result makes the repairs
        manager delete the issue. The automatic search deletes it when the
        clock is found. Without the integration loaded, or before it has
        read what it remembers, nothing can be requested or judged and the
        issue stays as well. With the automatic search switched off for the
        device's config entry no search would start; the automatic search
        drops the issue itself and the flow says why. The issue is dismissed
        (``async_create_entry``) only when nothing is left to repair: the
        device has no failed search any more.
        """
        if user_input is not None:
            manager = self._manager()
            if manager is None:
                return self._abort("integration_not_loaded")
            if not self._device_id:
                return self.async_create_entry(data={})
            result = await manager.async_request_retry(self._device_id)
            reason = _RETRY_ABORT_REASONS.get(result)
            if reason is not None:
                return self._abort(reason)
            return self.async_create_entry(data={})
        return self._show_form("confirm")

    async def async_step_stop(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Stop the requested full search, and keep the issue open.

        The issue goes back to what it was before the request, a request or
        a finding (``async_cancel_request``), so the flow ends with
        ``async_abort``. A search that ended meanwhile is reported as such;
        the issue is dismissed only when nothing is left to repair.
        """
        if user_input is not None:
            manager = self._manager()
            if manager is None:
                return self._abort("integration_not_loaded")
            if not self._device_id:
                return self.async_create_entry(data={})
            result = await manager.async_cancel_request(self._device_id)
            reason = _CANCEL_ABORT_REASONS.get(result)
            if reason is not None:
                return self._abort(reason)
            return self.async_create_entry(data={})
        return self._show_form("stop")

    def _show_form(self, step_id: str) -> FlowResult:
        """Show a step with the device's name and the issue's placeholders."""
        label = device_label(self.hass, self._device_id) if self._device_id else ""
        # The step text uses the issue's placeholders (``hours``, ``targets``)
        # as well; passed here, as Home Assistant's ``ConfirmRepairFlow`` does,
        # so that the form does not rely on the frontend to merge them in.
        placeholders: dict[str, str] = {}
        if self._device_id:
            issue = ir.async_get(self.hass).async_get_issue(
                DOMAIN, beacon_clock_not_found_issue_id(self._device_id)
            )
            if issue is not None and issue.translation_placeholders:
                placeholders.update(issue.translation_placeholders)
        placeholders["device"] = label
        return self.async_show_form(
            step_id=step_id,
            data_schema=vol.Schema({}),
            description_placeholders=placeholders,
        )


class OrphanedTokenFilesRepairFlow(RepairsFlow):  # type: ignore[misc]
    """Delete the token files that no config entry owns, after confirmation."""

    def __init__(self) -> None:
        """Start without a list; the first step reads it from the disk."""
        self._shown: OrphanScan | None = None

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Entry point: show the confirmation step."""
        return await self.async_step_confirm()

    async def async_step_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """Show what is on disk now; delete only files that were shown."""
        try:
            if user_input is not None and self._shown is not None:
                deleted, failed = await async_delete(self.hass, self._shown.orphans)
                await async_refresh_issue(self.hass)
                if failed:
                    return self.async_abort(
                        reason="files_not_deleted",
                        description_placeholders={
                            "deleted": str(deleted),
                            "failed": str(failed),
                        },
                    )
                return self.async_create_entry(data={})
            self._shown = await async_scan(self.hass)
        except OSError:
            return self.async_abort(reason="storage_not_readable")
        if not self._shown.orphans:
            await async_refresh_issue(self.hass)
            return self.async_abort(reason="nothing_to_delete")
        return self.async_show_form(
            step_id="confirm",
            data_schema=vol.Schema({}),
            description_placeholders=self._shown.placeholders,
        )


async def async_create_fix_flow(
    hass: HomeAssistant,
    issue_id: str,
    data: dict[str, str | int | float | None] | None,
) -> RepairsFlow:
    """Create the fix flow for a fixable Google Find My Device issue.

    The automatic-polling notice (``automatic_polling_default_off_{entry_id}``)
    only needs a confirmation. ``beacon_clock_not_found_{device_id}`` maps to
    the flow that requests one more beacon clock search; the device id is read
    from the issue ``data``. Every other fixable issue
    (``fcm_reauth_required_{entry_id}``) maps to the reauth repair; the affected
    entry id is read from the issue ``data`` payload set by
    ``_async_raise_reauth_issue`` in ``Auth/fcm_receiver_ha.py``.
    """
    if issue_id.startswith(f"{ISSUE_AUTOMATIC_POLLING_DEFAULT_OFF_KEY}_"):
        return ConfirmRepairFlow()
    if issue_id.startswith(f"{ISSUE_BEACON_CLOCK_NOT_FOUND_KEY}_"):
        device_id_raw = (data or {}).get("device_id")
        return BeaconClockSearchRepairFlow(
            device_id_raw if isinstance(device_id_raw, str) else None
        )
    if issue_id.startswith(f"{ISSUE_ORPHANED_TOKEN_FILES_KEY}_"):
        return OrphanedTokenFilesRepairFlow()
    entry_id_raw = (data or {}).get("entry_id")
    entry_id = entry_id_raw if isinstance(entry_id_raw, str) else None
    return FcmReauthRepairFlow(entry_id)
