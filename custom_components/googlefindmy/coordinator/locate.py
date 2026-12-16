"""Locate operations for GoogleFindMyCoordinator.

This module contains location-related methods extracted from main.py.

Methods moved here:
- _normalize_coords: Validate and normalize latitude/longitude
- can_play_sound: Check if Play Sound is enabled for device
- _get_device_lock: Get or create device-specific lock
- can_request_location: Check if manual locate is allowed
- async_locate_device: Locate a device using the native async API
- async_play_sound: Play sound on a device
- async_stop_sound: Stop sound on a device
- note_sound_feedback / subscribe_ring_events: ring events from push 3
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast

from aiohttp import ClientConnectionError, ClientError
from homeassistant.exceptions import ConfigEntryAuthFailed, HomeAssistantError

from .._reauth_reason import ReauthReasonCode
from ..Auth.log_safety import describe_exception, exception_origin
from ..const import (
    LOCATE_BUTTON_MIN_AFTER_SEND_S,
    STOP_SOUND_DELAY_AFTER_RING_START_S,
    STOP_SOUND_RING_START_WAIT_MAX_S,
    TRACKER_POLL_INTERVAL_MIN_S,
    PlaySoundOutcome,
    SoundDispatchOutcome,
    StopSoundOutcome,
)
from ..location_row_markers import POSITION_REUSED_KEY
from ..NovaApi.ExecuteAction.LocateTracker.decrypt_locations import (
    DecryptionError,
    OwnerKeyLookupTransientError,
    OwnerKeyVersionUnavailableError,
    StaleOwnerKeyError,
)
from ..NovaApi.ExecuteAction.LocateTracker.location_request import (
    LocationRequestNotAcceptedError,
)
from ..NovaApi.nova_request import (
    NovaAuthError,
    NovaHTTPError,
    NovaLogicError,
    NovaProtobufDecodeError,
    NovaRateLimitError,
    is_credential_rejection,
)
from ..NovaApi.util import generate_random_uuid
from ..phone_identity import is_phone_id
from ..sound_pair import PairState, pair_state
from ..SpotApi.spot_request import SpotAuthPermanentError
from ._mixin_typing import _MixinBase
from .helpers.cache import (
    SOUND_UUID_MAX_AGE_S,
    carry_reused_accuracy,
    is_sound_uuid_expired,
    substitute_zone_accuracy,
)
from .helpers.geo import MIN_PHYSICAL_ACCURACY_M
from .helpers.locate_clock import (
    ensure_locate_counts,
    ensure_locate_stamps,
    stamp_on_dispatch,
)
from .helpers.poll_schedule import REQUEST_SKIPPED_FLOOR, finite_or_none
from .ring_sessions import RingEvent, RingSessions, WaitResult

if TYPE_CHECKING:
    from ..ProtoDecoders.decoder import SoundActionFeedback

_LOGGER = logging.getLogger(__name__)

# Cooldown guardrails for owner purge window
_COOLDOWN_OWNER_MIN_S = 60.0
_COOLDOWN_OWNER_MAX_S = 600.0


def _clamp(value: float, min_val: float, max_val: float) -> float:
    """Clamp a value between min and max."""
    return max(min_val, min(max_val, value))


def _coordinate_in_range(value: float, bound: float) -> bool:
    """Return True when ``value`` is finite and within ``[-bound, bound]``."""
    return math.isfinite(value) and -bound <= value <= bound


def _as_float(value: object) -> float | None:
    """Return ``float(value)``, or None when it cannot be converted.

    ``OverflowError`` (an integer beyond the float range) counts as not
    convertible, so such a fix is rejected like any other bad value.
    """
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError):
        return None


def _log_rejected_device(device_label: str | None) -> None:
    """Name the device of a rejected fix at DEBUG only.

    Polling repeats unattended, and the label can be a user-provided device
    name, which AGENTS.md keeps out of records above DEBUG.
    """
    if device_label:
        _LOGGER.debug("Rejected coordinates belong to %s", device_label)


def _coordinate_kind(value: object) -> str:
    """Describe a rejected coordinate without echoing it.

    AGENTS.md forbids precise coordinates in logs, and a rejected value can
    still carry one (for example ``"48.137,"``). Only a fixed label is
    returned, so the log line names the defect, never the value.
    """
    if isinstance(value, str):
        return "text"
    if isinstance(value, (bytes, bytearray)):
        return "bytes"
    if isinstance(value, Mapping):
        return "a mapping"
    if isinstance(value, (list, tuple)):
        return "a sequence"
    return "another type"


class LocateOperations(_MixinBase):
    """Locate operations mixin for GoogleFindMyCoordinator.

    This class contains methods that handle device location requests,
    including coordinate validation and location management.
    """

    # Attribute declaration for mypy (actual value set in GoogleFindMyCoordinator.__init__)
    _is_polling: bool

    def _normalize_coords(
        self,
        payload: dict[str, Any],
        *,
        device_label: str | None = None,
        warn_on_invalid: bool = True,
    ) -> bool:
        """Validate and normalize latitude/longitude (and optionally accuracy).

        - Accepts numeric-like strings and converts them to floats.
        - Rejects NaN/Inf and out-of-range values.
        - Writes normalized floats back into `payload` when valid.
        - Normalizes `accuracy` to a finite float if present (best-effort).

        Returns:
            True if latitude/longitude are present and valid after normalization.
            False if coordinates are missing or invalid.

        Side effects:
            - Increments `invalid_coords` on invalid input.
            - Logs warnings for invalid data (unless warn_on_invalid=False).
        """
        lat = payload.get("latitude")
        lon = payload.get("longitude")
        if lat is None or lon is None:
            # Missing coordinates is not an error per se (semantic-only is valid).
            return False

        lat_f = _as_float(lat)
        lon_f = _as_float(lon)
        if lat_f is None or lon_f is None:
            self.increment_stat("invalid_coords")
            if warn_on_invalid:
                lat_state = "ok" if lat_f is not None else f"is {_coordinate_kind(lat)}"
                lon_state = "ok" if lon_f is not None else f"is {_coordinate_kind(lon)}"
                _LOGGER.warning(
                    "Ignoring invalid (non-numeric) coordinates: lat %s, lon %s",
                    lat_state,
                    lon_state,
                )
                _log_rejected_device(device_label)
            return False

        if not (
            _coordinate_in_range(lat_f, 90.0) and _coordinate_in_range(lon_f, 180.0)
        ):
            self.increment_stat("invalid_coords")
            if warn_on_invalid:
                _LOGGER.warning(
                    "Ignoring out-of-range/invalid coordinates: lat %s, lon %s",
                    "ok" if _coordinate_in_range(lat_f, 90.0) else "invalid",
                    "ok" if _coordinate_in_range(lon_f, 180.0) else "invalid",
                )
                _log_rejected_device(device_label)
            return False

        # Write back normalized floats
        payload["latitude"] = lat_f
        payload["longitude"] = lon_f

        # Best-effort normalize accuracy (if present).
        # The Android Location API uses 0.0 as an error code ("no accuracy").
        # Modern dual-frequency GNSS can achieve sub-meter accuracy, so we only
        # filter the error code (< 0.001m) and negative values.
        acc = payload.get("accuracy")
        if acc is not None:
            try:
                acc_f = float(acc)
                if math.isfinite(acc_f) and acc_f >= MIN_PHYSICAL_ACCURACY_M:
                    payload["accuracy"] = acc_f
                else:
                    # Error code (0.0), negative, NaN, Inf - remove it
                    payload.pop("accuracy", None)
            except (TypeError, ValueError):
                # Accuracy malformed; remove it
                payload.pop("accuracy", None)

        return True

    def _sound_actions_known(self) -> bool:
        """Return True while the stored device list answers for the sound actions.

        False is transient for every device at once: the next device list that
        arrives ends it.
        """
        return bool(getattr(self, "_sound_actions_valid", False))

    def sound_pair_state(self, device_id: str) -> PairState:
        """Return the sound pair state of ``device_id`` from the stored list.

        ``"unknown"`` while no list answers the question: before the first
        list, after a fetch that raised and after an empty answer; also for a
        device whose entry reports no readable action. Otherwise the pair rule
        (``sound_pair.pair_state``) over the actions the device reported.
        **No network.**
        """
        if not self._sound_actions_known():
            return "unknown"
        return pair_state(
            (self._device_caps.get(device_id) or {}).get("supported_actions")
        )

    def can_play_sound(self, device_id: str) -> bool:
        """Return True if 'Play Sound' should be enabled for the device.

        **No network in availability path.** The pair rule comes first: only a
        device whose reported actions complete the phone pair (1, 5) or the
        tracker pair (31, 32) can play a sound. Then the push cooldown, for
        every device with a complete pair, phones without a canonical ID
        included: while the push transport is not ready and a cooldown after a
        failed request runs, Play stays unavailable.
        """
        if self.sound_pair_state(device_id) != "complete":
            return False
        push_blocked = self._api_push_ready() is False
        if push_blocked and time.monotonic() < self._push_cooldown_until:
            _LOGGER.debug("Play sound unavailable: push cooldown active")
            return False
        return True

    def can_stop_sound(self, device_id: str) -> bool:
        """Return True if 'Stop Sound' should be enabled for the device.

        **No network in availability path.** Stop follows the pair rule alone:
        a complete pair offers Stop, also during a push cooldown, so a sound
        that is already playing can still be stopped.
        """
        return self.sound_pair_state(device_id) == "complete"

    # ---------------------------- Public control / Locate gating ------------
    def _get_device_lock(self, device_id: str) -> asyncio.Lock:
        """Get or create a lock for a specific device.

        This prevents race conditions when multiple concurrent locate requests
        target the same device (e.g., rapid UI clicks or parallel service calls).
        """
        # Created lazily for coordinators built without __init__; the poll
        # cycle takes the lock of each tracker it requests.
        locks = getattr(self, "_device_action_locks", None)
        if locks is None:
            locks = {}
            self._device_action_locks = locks
        lock = locks.get(device_id)
        if lock is None:
            lock = asyncio.Lock()
            locks[device_id] = lock
        return lock

    def tracker_request_floor_s(self) -> int:
        """Return the least time between two requests for one tracker, seconds."""
        return max(TRACKER_POLL_INTERVAL_MIN_S, int(self.min_poll_interval))

    def _floor_blocks(self, device_id: str) -> bool:
        """Return True while the last request of ``device_id`` is within the floor.

        Every request with a POST stamp counts, whether or not its answer
        brought a location; an attempt that stopped before its POST left no
        stamp and blocks nothing.
        """
        stamp = finite_or_none(
            (getattr(self, "_locate_requested_mono", None) or {}).get(device_id)
        )
        if stamp is None:
            return False
        # Same sum as the due time (``eligible_at``), so a tracker the
        # schedule calls due is never refused here by a rounding difference.
        return time.monotonic() < stamp + self.tracker_request_floor_s()

    def _last_seen_mono(self, device_id: str) -> float | None:
        """Return ``last_seen`` of the current location on the monotonic clock.

        Never later than now; ``None`` without a usable ``last_seen``.
        """
        row = (getattr(self, "_device_location_data", None) or {}).get(device_id)
        seen = finite_or_none(row.get("last_seen")) if isinstance(row, dict) else None
        if seen is None:
            return None
        now_mono = time.monotonic()
        return min(now_mono, now_mono - (time.time() - seen))

    def _locate_release_at(self, device_id: str) -> float | None:
        """Return when the locate button of ``device_id`` is free again, or ``None``.

        On the phone route and without a usable ``last_seen`` that is the
        floor after the last POST. On the tracker route the button is free
        once the floor has passed since that report, at the earliest
        ``LOCATE_BUTTON_MIN_AFTER_SEND_S`` after the POST and never later
        than the floor after it: a request whose report was old may be
        repeated sooner by hand.
        """
        stamp = finite_or_none(
            (getattr(self, "_locate_requested_mono", None) or {}).get(device_id)
        )
        if stamp is None:
            return None
        floor = float(self.tracker_request_floor_s())
        if self.is_on_phone_route(device_id):
            return stamp + floor
        seen = self._last_seen_mono(device_id)
        if seen is None:
            return stamp + floor
        return min(
            stamp + floor, max(stamp + LOCATE_BUTTON_MIN_AFTER_SEND_S, seen + floor)
        )

    def _press_blocks(self, device_id: str) -> bool:
        """Return True while a press of the locate button must not send."""
        release_at = self._locate_release_at(device_id)
        return release_at is not None and time.monotonic() < release_at

    def _can_send_locate(self, device_id: str, *, press: bool = False) -> bool:
        """Return True if a manual locate of ``device_id`` may send now.

        Checks the ignore list, a locate in flight and the floor (for a press
        of the button: the release time of ``_locate_release_at``). The device
        lock is not checked here: ``async_locate_device`` holds it while it
        asks.
        """
        if self.is_ignored(device_id):
            return False
        if device_id in self._locate_inflight:
            return False
        if press:
            return not self._press_blocks(device_id)
        return not self._floor_blocks(device_id)

    def can_request_location(self, device_id: str) -> bool:
        """Return True if a manual 'Locate now' request is currently allowed.

        Gate conditions, all for this tracker only:
          - no request running for it, manual or automatic (device lock),
          - not ignored and no locate in flight,
          - its last POST is not within ``tracker_request_floor_s()``.
        A request for another tracker, or a running poll cycle, does not
        block. Push readiness is checked lazily when submitting the request so
        the UI can stay responsive while the transport recovers.
        """
        return not self._get_device_lock(device_id).locked() and self._can_send_locate(
            device_id
        )

    def can_press_locate(self, device_id: str) -> bool:
        """Return True if the locate button of ``device_id`` may be pressed now.

        Like ``can_request_location``, but on the tracker route the floor is
        replaced by the release time of ``_locate_release_at``. A press is
        only treated as such when it carries a user (``services.py``).
        """
        return not self._get_device_lock(device_id).locked() and self._can_send_locate(
            device_id, press=True
        )

    def _reanchor_on_manual_locate(self, device_id: str) -> None:
        """Anchor the automatic schedule of ``device_id`` on this manual locate.

        The anchor is the POST stamp of the request (``_locate_requested_mono``),
        the moment Google was asked; without a usable stamp it is now. The
        caller then publishes with ``push_updated(..., reset_baseline=False)``:
        anchoring again there would move the schedule to the end of the
        request, later by the request's duration.
        """
        stamps = getattr(self, "_locate_requested_mono", None) or {}
        stamp = finite_or_none(stamps.get(device_id))
        self._reanchor_poll_schedule(
            device_id, stamp if stamp is not None else time.monotonic()
        )
        self._persist_poll_anchors()
        self._async_rearm_poll_wake()

    # ---------------------------- Passthrough API ---------------------------
    async def async_locate_device(
        self, device_id: str, *, button_press: bool = False
    ) -> dict[str, Any]:
        """Locate a device using the native async API (no executor).

        UX & gating:
          - Reject at once, without waiting, while a request for this tracker
            runs (its device lock is held); no path waits for the lock.
          - Under the lock reject if `_can_send_locate()` is False (floor after
            the last POST, for a button press the release time).
          - Mark the request as in-flight and notify listeners via
            `async_update_listeners()`, which does not move the refresh tick.
          - After releasing the lock notify listeners again and arm the
            wake-up time of the account.

        Args:
            device_id: The canonical ID of the device.
            button_press: The locate button was pressed by a user
                (`services.py`); the release time replaces the floor.

        Returns:
            A dictionary containing the location data (empty dict on gating).

        Corrections:
            - Persist the received location data into the coordinator cache.
            - Mirror the Google Home spam filter used by the polling path.
            - Preserve previous coordinates for semantic-only locations.
            - Validate coordinates/accuracy and apply significance gating.
            - Anchor the tracker's poll schedule on the POST stamp of this
              locate, then push a fresh snapshot via
              `push_updated([device_id], reset_baseline=False)`.
        """
        # Import helpers lazily to avoid circular imports
        from .helpers.cache import sanitize_decoder_row as _sanitize_decoder_row
        from .helpers.subentry import (
            normalize_epoch_seconds as _normalize_epoch_seconds,
        )

        name = self.get_device_display_name(device_id) or device_id

        # Acquire per-device lock to prevent race conditions on concurrent requests
        lock = self._get_device_lock(device_id)
        if self._get_device_lock(device_id).locked():
            self._warn_locate_refused(device_id, name)
            return {}
        try:
            async with lock:
                if not self._can_send_locate(device_id, press=button_press):
                    self._warn_locate_refused(device_id, name)
                    return {}

                if not self._api_push_ready():
                    # Only hard-block during the post-failure cooldown window;
                    # otherwise allow the attempt (mirrors can_play_sound logic).
                    if time.monotonic() < self._push_cooldown_until:
                        _LOGGER.warning(
                            "Manual locate for %s blocked (push transport recovering).",
                            name,
                        )
                        return {}
                    _LOGGER.debug(
                        "Push transport not confirmed ready for %s; attempting locate anyway.",
                        name,
                    )

                # Enter in-flight; the button greys out without moving the tick.
                self._locate_inflight.add(device_id)
                self.async_update_listeners()

                google_home_filter = self._get_google_home_filter()

                try:
                    # The transport stamps the device immediately before it POSTs
                    # the request, not here: an attempt that stops in its push or
                    # token phase leaves no stamp a reader could log in the meantime
                    # (helpers/locate_clock.py). Created lazily for coordinators
                    # built without __init__.
                    self._locate_requested_mono = ensure_locate_stamps(
                        getattr(self, "_locate_requested_mono", None)
                    )
                    # The same POST counts the request as manual (#242).
                    self._locate_request_counts = ensure_locate_counts(
                        getattr(self, "_locate_request_counts", None)
                    )
                    with stamp_on_dispatch(
                        self._locate_requested_mono,
                        device_id,
                        counts=self._locate_request_counts,
                        kind="manual",
                    ):
                        location_data = await self._async_guarded_request(
                            device_id,
                            lambda: self.api.async_get_device_location(device_id, name),
                            outer_timeout=None,
                            press=button_press,
                        )

                    if location_data is REQUEST_SKIPPED_FLOOR:
                        self._warn_locate_refused(device_id, name)
                        return {}

                    if not location_data:
                        # The inner FCM-wait timeout logs at DEBUG only, so without
                        # this record a locate that got no answer leaves nothing at
                        # INFO (the error branches in api.py log their own WARNING or
                        # ERROR before returning empty). An automation can repeat the
                        # invocation, so the INFO record carries the canonical id and
                        # the display name stays at DEBUG (AGENTS.md section 5 (b)).
                        _LOGGER.info(
                            "Manual locate for device %s returned no location data",
                            device_id,
                        )
                        _LOGGER.debug(
                            "Manual locate without location data for %s", name
                        )
                        return {}

                    # A result WITH content, and only that, proves on this path that
                    # the credentials worked -- the same rule the sound handlers
                    # state at their own sites. An empty return proves only that
                    # nothing raised, and it reaches this method from several
                    # pre-accept failures as well as from a healthy idle tag, so the
                    # guard above runs first. It used not to, and a manual locate on
                    # an idle tag then wiped a pending credential finding raised by
                    # another device.
                    #
                    # The reset sits here and NOT further down, behind the coordinate
                    # check: a record carrying only `last_seen` is an authenticated
                    # server answer. The method returns {} for it, but the account
                    # was accepted, and refusing to count that would be the same
                    # error in the opposite direction.
                    self._set_auth_state(failed=False)

                    # Manual locate is upward-only for the reauth budget and never
                    # consumes the poll-only decrypt-proof hint; drop it here (after the
                    # empty guard, so location_data is a non-empty dict) so it cannot
                    # leak into the cached payload or the returned dict (mirrors the
                    # _report_hint stripping discipline).
                    location_data.pop("_decrypt_proven", None)

                    self._record_semantic_label(location_data, device_id=device_id)

                    cached_loc = self._device_location_data.get(device_id)
                    is_replay = False
                    if isinstance(cached_loc, Mapping):
                        new_ts = _normalize_epoch_seconds(
                            location_data.get("last_seen")
                        )
                        old_ts = _normalize_epoch_seconds(cached_loc.get("last_seen"))
                        if (
                            new_ts is not None
                            and old_ts is not None
                            and new_ts == old_ts
                        ):
                            is_replay = True

                    location_data["is_replayed"] = is_replay

                    # Tally the REPORTED accuracy class here (#216); see the identical
                    # call in the poll loop for the full reasoning. Same position for
                    # the same two reasons: before the fusion, which may reject and
                    # return, and before any substitution of the value (semantic
                    # mapping, Google-Home filter, semantic-only preserve). And the
                    # same replay rule: repeated manual locates without a new report
                    # must not enter the distribution more than once.
                    if self.claim_report_for_tally(device_id, location_data):
                        self.count_accuracy_class(location_data)
                    location_data["_accuracy_counted"] = True

                    mapping_applied = self._apply_semantic_mapping(location_data)

                    # --- Parity with polling path: Google Home semantic spam filter --------
                    # Consume coordinate substitution from the filter when needed.
                    semantic_name = location_data.get("semantic_name")
                    if (
                        not mapping_applied
                        and not is_replay
                        and semantic_name
                        and google_home_filter is not None
                    ):
                        try:
                            (should_filter, replacement_attrs) = (
                                google_home_filter.should_filter_detection(
                                    device_id, semantic_name
                                )
                            )
                        except Exception as gf_err:
                            _LOGGER.debug(
                                "Google Home filter error for %s: %s", name, gf_err
                            )
                        else:
                            if should_filter:
                                _LOGGER.debug(
                                    "Filtering out Google Home spam detection for %s (manual locate)",
                                    name,
                                )
                                # Successful but filtered: anchor the schedule on this
                                # request and refresh UI.
                                self._reanchor_on_manual_locate(device_id)
                                self.push_updated([device_id], reset_baseline=False)
                                return {}
                            if replacement_attrs:
                                prev_location = self._device_location_data.get(
                                    device_id
                                )
                                keep_previous_precise = (
                                    self._should_preserve_precise_home_coordinates(
                                        prev_location, replacement_attrs
                                    )
                                )

                                location_data = dict(location_data)
                                if keep_previous_precise and prev_location is not None:
                                    _LOGGER.debug(
                                        "Google Home filter: %s detected at '%s' (manual locate), preserving previous precise coordinates",
                                        name,
                                        semantic_name,
                                    )
                                    location_data["latitude"] = prev_location[
                                        "latitude"
                                    ]
                                    location_data["longitude"] = prev_location[
                                        "longitude"
                                    ]
                                    # Carry the producer flag with the reused accuracy so
                                    # a preserved estimated fallback is not reclassified
                                    # as a real measurement downstream.
                                    carry_reused_accuracy(location_data, prev_location)
                                else:
                                    if (
                                        "latitude" in replacement_attrs
                                        and "longitude" in replacement_attrs
                                    ):
                                        location_data["latitude"] = (
                                            replacement_attrs.get("latitude")
                                        )
                                        location_data["longitude"] = (
                                            replacement_attrs.get("longitude")
                                        )
                                    if (
                                        "radius" in replacement_attrs
                                        and replacement_attrs.get("radius") is not None
                                    ):
                                        substitute_zone_accuracy(
                                            location_data,
                                            replacement_attrs["radius"],
                                        )
                                # Clear semantic name so HA Core's zone engine determines the final state.
                                location_data["semantic_name"] = None
                    location_data.pop("is_replayed", None)
                    # ----------------------------------------------------------------------

                    # Preserve previous coordinates if only semantic location is provided.
                    if (
                        location_data.get("latitude") is None
                        or location_data.get("longitude") is None
                    ) and location_data.get("semantic_name"):
                        prev = self._device_location_data.get(device_id, {})
                        if prev:
                            # Assigned as a whole, like the poll path: the decoder
                            # sends both keys as None, and a single coordinate or
                            # a place's radius must not mix with the cached fix.
                            location_data["latitude"] = prev.get("latitude")
                            location_data["longitude"] = prev.get("longitude")
                            carry_reused_accuracy(location_data, prev)
                            location_data["status"] = (
                                "Semantic location; preserving previous coordinates"
                            )

                    # Validate/normalize coordinates (and accuracy if present).
                    if not self._normalize_coords(location_data, device_label=name):
                        if not location_data.get("semantic_name"):
                            _LOGGER.debug(
                                "No location data (coordinates or semantic name) available for %s in manual locate.",
                                name,
                            )
                        return {}

                    # Prepare a copy for gating/cooldown application
                    slot = dict(location_data)
                    slot.setdefault("last_updated", time.time())

                    # Report-type cooldown removed: location_poll_interval already
                    # regulates polling frequency; the 600s cooldown caused stale updates.
                    # Popped here: update_device_cache counts a hint it still sees.
                    report_hint = slot.pop("_report_hint", None)

                    # Sanitize invariants + derive labels before significance gating
                    slot = _sanitize_decoder_row(slot)

                    if not self._apply_weighted_location_fusion(device_id, slot):
                        return {}

                    slot["_fusion_preapplied"] = True

                    # One count per accepted crowd report, after the fusion like the
                    # poll and push paths. The hint and the label used to be counted
                    # separately, so a CROWDSOURCED report (which always carries a
                    # hint) counted twice, and a report the fusion rejected once.
                    if report_hint or slot.get("source_label") == "crowdsourced":
                        self.increment_stat("crowd_sourced_updates")

                    # Commit to cache (update_device_cache ensures last_updated and stats)
                    self.update_device_cache(device_id, slot, source="locate")

                    # Successful manual locate: anchor the automatic schedule of
                    # this tracker on the request. The floor after its POST
                    # (``_floor_blocks``) keeps both paths from asking again.
                    self._reanchor_on_manual_locate(device_id)

                    # Touch presence for the device (a fresh interaction implies it exists)
                    self._present_last_seen[device_id] = time.monotonic()

                    self.push_updated([device_id], reset_baseline=False)
                    # The caller gets the report without the mark of a copied
                    # position, which only the fusion reads. The mark of a
                    # substituted zone radius stays: it qualifies the number.
                    result = dict(location_data or {})
                    result.pop(POSITION_REUSED_KEY, None)
                    return result
                except SpotAuthPermanentError as auth_err:
                    self._set_auth_state(
                        failed=True,
                        reason=f"Auth failed during manual locate: {auth_err}",
                    )
                    # FIX 3: direct reauth site (no exception bubbles to a coordinator
                    # catch), so record the classified reason directly. The condition
                    # is a generic Spot-transport auth failure (SpotAuthPermanentError
                    # is raised only in spot_request.py, e.g. "AAS token invalid after
                    # refresh"), so it maps to SPOT_AUTH_PERMANENT -- the same code the
                    # poll-cycle equivalent uses (polling.py) -- not an owner-key code.
                    self.record_reauth_reason(
                        ReauthReasonCode.SPOT_AUTH_PERMANENT,
                        origin="locate.py:async_locate_device:spot_auth",
                    )
                    entry = getattr(self, "config_entry", None)
                    reauth_started = False
                    if entry is not None:
                        try:
                            # ``ConfigEntry.async_start_reauth`` is a synchronous
                            # ``@callback`` returning ``None`` (it schedules the flow
                            # itself). Awaiting it would raise ``TypeError`` on the
                            # ``None`` result, which the broad ``except`` below would
                            # swallow, leaving ``reauth_started`` False and emitting
                            # the wrong user message. Call it without ``await``.
                            entry.async_start_reauth(self.hass)
                            reauth_started = True
                        except Exception as reauth_err:  # pragma: no cover - defensive
                            _LOGGER.debug(
                                "Failed to start reauth flow after manual locate auth error: %s",
                                reauth_err,
                            )
                    message = (
                        "Authentication for Google Find My Device expired; "
                        "re-authentication has been started."
                        if reauth_started
                        else "Authentication for Google Find My Device expired; please re-authenticate."
                    )
                    raise HomeAssistantError(message) from auth_err
                except ConfigEntryAuthFailed as auth_exc:
                    # Mark error and request a refresh; no need to re-raise here for manual action.
                    self._set_auth_state(
                        failed=True,
                        reason=f"Auth failed during manual locate: {auth_exc}",
                    )
                    try:
                        await self.async_request_refresh()
                    except Exception:
                        pass
                    return {}
                except NovaAuthError as auth_err:
                    # Branch on the STATUS, never on the type. A device removed from
                    # the account arrived here as an auth error and flipped the
                    # integration-wide auth state: Repairs issue, EVENT_AUTH_ERROR,
                    # diagnostic sensor on. The sign-in was fine the whole time.
                    # api passes such a status through instead of returning {}, so a
                    # manual locate on a deleted tracker reaches this branch and not
                    # the success path above. That mattered more than it does now:
                    # the success path used to call _set_auth_state(failed=False)
                    # BEFORE the empty guard and would have CLEARED a pending auth
                    # error for every 5xx and every empty result. It no longer does
                    # -- the reset sits behind the empty guard now -- so this branch
                    # is the second line of defence rather than the only one.
                    if not is_credential_rejection(auth_err):
                        _LOGGER.warning(
                            "Manual locate for %s failed (client error): HTTP %s - %s",
                            name,
                            getattr(auth_err, "status", "?"),
                            auth_err,
                        )
                        self.note_error(
                            auth_err, where="async_locate_device", device=name
                        )
                        return {}

                    # Expected: Authentication/permission issue from Nova API
                    _LOGGER.warning(
                        "Manual locate for %s failed (authentication): HTTP %s - %s",
                        name,
                        getattr(auth_err, "status", "?"),
                        auth_err,
                    )
                    self._set_auth_state(
                        failed=True, reason=f"Nova auth error: {auth_err}"
                    )
                    self.note_error(auth_err, where="async_locate_device", device=name)
                    return {}
                except NovaRateLimitError as rate_err:
                    # Expected: Rate limiting from Nova API (429 Too Many Requests)
                    _LOGGER.warning(
                        "Manual locate for %s rate-limited by Google: %s",
                        name,
                        rate_err,
                    )
                    self.note_error(rate_err, where="async_locate_device", device=name)
                    return {}
                except NovaHTTPError as http_err:
                    # Expected: Server errors from Nova API (5xx)
                    _LOGGER.warning(
                        "Manual locate for %s failed (server error): HTTP %s - %s",
                        name,
                        getattr(http_err, "status", "?"),
                        http_err,
                    )
                    self.note_error(http_err, where="async_locate_device", device=name)
                    return {}
                except NovaLogicError as logic_err:
                    # Expected: Logic error from Protobuf response (e.g., invalid device ID)
                    _LOGGER.warning(
                        "Manual locate for %s failed (API logic error): Code %s - %s",
                        name,
                        getattr(logic_err, "code", "?"),
                        getattr(logic_err, "message", str(logic_err)),
                    )
                    self.note_error(logic_err, where="async_locate_device", device=name)
                    return {}
                except NovaProtobufDecodeError as decode_err:
                    # Expected: Malformed Protobuf response
                    _LOGGER.warning(
                        "Manual locate for %s failed (decode error): %s",
                        name,
                        decode_err,
                    )
                    self.note_error(
                        decode_err, where="async_locate_device", device=name
                    )
                    return {}
                except OwnerKeyVersionUnavailableError as gap_err:
                    # Owner-key version gap (issue #246): per tracker, never
                    # account-wide. Record it through the shared entry point (status
                    # owner_key_version_unavailable, no account counter) and return an
                    # empty result. Must precede the DecryptionError handler below.
                    self.note_decrypt_failure(stale=False, error=gap_err, device=name)
                    self.note_error(gap_err, where="async_locate_device", device=name)
                    return {}
                except StaleOwnerKeyError as stale_err:
                    # Per-tracker outdated owner key: an account-wide reauth would not
                    # fix a single outdated tracker. Record it through the shared entry
                    # point (per-tracker log, no account counter) and return an empty
                    # result rather than a generic HomeAssistantError. Must precede the
                    # DecryptionError handler below -- it is a subclass.
                    self.note_decrypt_failure(stale=True, error=stale_err, device=name)
                    self.note_error(stale_err, where="async_locate_device", device=name)
                    return {}
                except OwnerKeyLookupTransientError as transient_err:
                    # Transient owner-key lookup miss (partial server response,
                    # network/gRPC failure). NOT a credential defect: do NOT feed the
                    # account-wide reauth counter and do NOT escalate. Treat it as a
                    # plain skip (empty result), like a "no pending report" cycle, so a
                    # transient single-device failure never drives a spurious reauth.
                    # Must precede the DecryptionError handler; it is NOT a subclass, so
                    # this explicit catch keeps it out of the escalation path.
                    _LOGGER.debug(
                        "Manual locate for %s skipped (transient owner-key lookup): %s",
                        name,
                        transient_err,
                    )
                    self.note_error(
                        transient_err, where="async_locate_device", device=name
                    )
                    return {}
                except DecryptionError as dec_err:
                    # Account-wide stale/missing shared key. Feed the SAME escalation
                    # counter as the poll and push paths (single source of truth) so a
                    # user clicking "Locate" contributes to -- and can trigger -- the
                    # reauth flow instead of silently swallowing into a generic error.
                    # Below threshold: graceful empty result, like the poll path keeps
                    # polling. At threshold: start reauth (HA cannot refresh the shared
                    # key itself; the user must supply a fresh secrets.json).
                    #
                    # This path only advances the shared counter, never resets it: the
                    # authoritative reset is the poll loop's whole-cycle decrypt-clean
                    # gate. A manual locate cannot prove the key is healthy (an empty
                    # result means "no pending report", which decrypts nothing), so
                    # resetting here could mask a genuinely stale key. The next clean
                    # poll cycle reconciles the counter. Locate is an additional upward
                    # evidence source, not a reset surface.
                    should_reauth = self.note_decrypt_failure(
                        stale=False, error=dec_err, device=name
                    )
                    self.note_error(dec_err, where="async_locate_device", device=name)
                    if not should_reauth:
                        return {}
                    self._set_auth_state(
                        failed=True,
                        reason=(
                            "Location decryption keeps failing during manual locate; "
                            "the shared key is stale and a fresh secrets.json "
                            "(re-authentication) is required"
                        ),
                    )
                    # FIX 3: direct reauth site (a stale shared key needs fresh
                    # credentials); record the classified reason directly. This is the
                    # account-wide stale-shared-key decrypt condition, so it maps to
                    # DECRYPT_STALE_KEY -- the same code the poll-cycle equivalent uses
                    # (polling.py, _finalize_cycle_decrypt_state) -- not an AAS/token code.
                    self.record_reauth_reason(
                        ReauthReasonCode.DECRYPT_STALE_KEY,
                        origin="locate.py:async_locate_device:decrypt_stale_key",
                    )
                    entry = getattr(self, "config_entry", None)
                    reauth_started = False
                    if entry is not None:
                        try:
                            # async_start_reauth is a synchronous @callback returning
                            # None (it schedules the flow); awaiting it would raise on
                            # the None result. Call it without await, mirroring the
                            # SpotAuthPermanentError handler above.
                            entry.async_start_reauth(self.hass)
                            reauth_started = True
                        except Exception as reauth_err:  # pragma: no cover - defensive
                            _LOGGER.debug(
                                "Failed to start reauth flow after manual locate "
                                "decryption failure: %s",
                                reauth_err,
                            )
                    message = (
                        "Google Find My Device can no longer decrypt locations "
                        "(the shared key is stale); re-authentication has been started."
                        if reauth_started
                        else "Google Find My Device can no longer decrypt locations "
                        "(the shared key is stale); please re-authenticate."
                    )
                    raise HomeAssistantError(message) from dec_err
                except LocationRequestNotAcceptedError as not_accepted_err:
                    # The request never got past this integration's accept point. For the
                    # manual path that is an ordinary empty result, exactly as it
                    # looks to the user today -- a locate that found nothing. What
                    # changes is what does NOT happen on the way there: the
                    # `_set_auth_state(failed=False)` on the success path above is
                    # skipped by construction, so a 5xx can no longer clear the
                    # account's auth-failure state on its way through. That skip is
                    # the whole point of catching this here.
                    #
                    # Returns rather than raises, unlike the broad handler below: a
                    # failed request is not an "unexpected error" worth a red toast
                    # in the UI, and re-wrapping it into a `HomeAssistantError` would
                    # be a behaviour change this step does not intend. It must still
                    # sit BEFORE that handler, though -- `Exception` is the base, so
                    # the broad branch would otherwise claim it first.
                    #
                    # WARNING, not DEBUG. This path runs because someone asked for
                    # it -- a button press, an automation, or the `locate_device` /
                    # `locate_external` service -- so the failure has an audience and
                    # a moment. The poll loop logs the SAME condition at DEBUG, and
                    # that is the same rule rather than an inconsistency: it runs
                    # unattended and repeatedly. Leaving it at DEBUG here would have
                    # made a user ask for a locate, get nothing, and find nothing in
                    # the log at the default level.
                    #
                    # Two neighbours could be read as precedent, and exactly one of
                    # them is. NOT the `NovaRateLimitError` / `NovaHTTPError` handlers
                    # a few branches up, however tempting the symmetry: `api.py`
                    # answers both with `return {}` of its own (in `api.py`, the
                    # `except NovaRateLimitError` branch for the 429 and the
                    # `except NovaHTTPError` branch for the non-401/403 5xx; anchors
                    # rather than line numbers, which this file has already outrun
                    # twice), so neither type ever
                    # reaches this method and those two branches are dead on this
                    # path. Nor did this branch inherit their traffic -- before the
                    # request layer started raising, a 5xx returned `[]` from
                    # `location_request` and arrived here on the SUCCESS path, which
                    # is precisely the defect this catch exists to end. The live
                    # neighbour is `OwnerKeyLookupTransientError` a few branches up,
                    # which api.py does re-raise and which logs at DEBUG; the line
                    # between them is subject, not severity. That one is a miss on one
                    # tracker's owner key while the account is otherwise fine. This
                    # one is a request that never got past the accept point, which is
                    # what the same operation already treats as WARNING when it
                    # refuses to start (the in-flight/cooldown and push-recovery
                    # guards near the top of this method).
                    #
                    # Two costs of the promotion, both weighed rather than discovered
                    # later. First, this is not the first record for the incident:
                    # `location_request` writes one before every raise of this type --
                    # measured six, four WARNING and two ERROR, not just the three
                    # transport rungs. Those records are PATH-AGNOSTIC: the identical
                    # sentence appears for an unattended poll. What this line adds is
                    # that the failed request was a USER-INITIATED one, plus the stage
                    # that says where it stopped. That is the whole of its value, and
                    # it is thin for `no_fcm_token`, whose transport record already
                    # names the operation. It does NOT tell the user WHICH device --
                    # that half is at DEBUG, see below -- so do not defend this line
                    # with an identification it no longer performs. It is one line per
                    # user action, and the poll path stays at DEBUG, so nothing
                    # repeats unattended.
                    # Second, `name` falls back to the raw canonical id when no
                    # display name is cached (see where it is bound above). The rule
                    # is AGENTS.md section 5: the canonical id is a class (b)
                    # identifier (allowed at any level), the user-provided name is
                    # derived information, and section 5 states the level split
                    # itself, the "R6 / Count@WARNING, Name@DEBUG" pattern that
                    # `test_location_request_r6_name_sweep.py` states and that the
                    # signal class itself cites in its docstring. Because `name` may
                    # fall back to the id, the split is applied to the whole value.
                    # That is why the sentence is split the way the transport
                    # layer splits its own:
                    # the WARNING carries the operation and the reason, the identified
                    # half stays at DEBUG. An earlier revision of this step logged
                    # `name` in the WARNING and defended it as consistent with the
                    # sibling branches of this method, which do the same. The defence
                    # does not hold, and the reason is worth keeping: it was THIS step
                    # that raised the line from DEBUG to WARNING, so it was this step
                    # that put a possible device name into the default log. Section 5
                    # settles the question the neighbours raised: a record that
                    # answers one user action may name the device, a record that can
                    # repeat unattended keeps the name out (a count or an index may
                    # stand in its place). This branch is
                    # one line per user action, so naming would be allowed; it keeps
                    # the split anyway, because the DEBUG record beneath it already
                    # carries the device and the test pins exactly that shape.
                    _LOGGER.warning("Manual locate failed: %s", not_accepted_err)
                    _LOGGER.debug(
                        "Manual locate for %s failed (request not accepted): %s",
                        name,
                        not_accepted_err,
                    )
                    self.note_error(
                        not_accepted_err, where="async_locate_device", device=name
                    )
                    return {}
                except Exception as err:
                    short_err = self._short_error_message(err)
                    _LOGGER.error("Manual locate for %s failed: %s", name, short_err)
                    self.note_error(err, where="async_locate_device", device=name)
                    raise HomeAssistantError(
                        f"Manual locate for '{name}' failed due to an unexpected error. "
                        "Check logs for details."
                    ) from err
                finally:
                    self._locate_inflight.discard(device_id)
        finally:
            self.async_update_listeners()
            # After releasing the device lock: the button reads a free lock,
            # and the wake-up time counts this tracker again.
            self._async_rearm_poll_wake()

    def _warn_locate_refused(self, device_id: str, name: str) -> None:
        """Log a refused manual locate; the display name stays at DEBUG."""
        _LOGGER.warning(
            "Manual locate for device %s is currently disabled "
            "(request running or within the floor).",
            device_id,
        )
        _LOGGER.debug("Refused manual locate is for %s", name)

    def _cached_sound_uuid_is_stale(self, device_id: str) -> bool:
        """Return True if the device's cached Play Sound UUID has aged out.

        Mirrors the load-path expiry (#108) so the store-path overwrite guard
        and the Stop read-path agree with the reload filter on what "stale"
        means. A key with no tracked timestamp (e.g. tests that bypass
        ``__init__``, or pre-tracking entries) is treated as fresh here: only a
        present, genuinely aged timestamp marks the key stale, so a known-good
        cancel key is never dropped on incomplete state.
        """
        timestamps = getattr(self, "_sound_request_timestamps", None)
        if timestamps is None:
            return False
        existing_ts = timestamps.get(device_id)
        if existing_ts is None:
            return False
        return is_sound_uuid_expired(existing_ts, time.time(), SOUND_UUID_MAX_AGE_S)

    def _note_stop_transport_problem_without_extending(self) -> None:
        """Report a failed stop as a transport problem without LENGTHENING a live window.

        ``_note_push_transport_problem()`` does two things: it flags the
        transport ``DEGRADED``, and it sets ``_push_cooldown_until`` to
        ``monotonic() + cooldown_s`` ABSOLUTELY. The second part means calling
        it while a window is already running restarts that window instead of
        topping it up. Only the restart is unwanted here, so the call is made
        in full and the window is put back afterwards -- skipping the call
        outright would also drop the status flag, and a transport that just
        failed must not keep reporting itself healthy because a location push
        happened to arrive earlier in the same window.

        Reaching this code with a live window is close to new. Before the
        correlated-stop exception in the gate, ``async_stop_sound`` returned
        SUPPRESSED as its first statement whenever ``_api_push_ready()`` said
        no, and a running window is one of the reasons it says no; only the
        interleaving below could get past that.

        What the restart would cost: the stop button has no availability guard
        that a running window closes (``can_stop_sound`` follows the sound pair
        rule alone), so a user pressing Stop during an outage would push the
        end of the window forward with every press. The window would still be
        bounded -- it never outlives ``last press + cooldown_s`` -- but it also
        gates manual locate and Play Sound for every device (see
        ``can_play_sound()``), and those stay disabled for as long as the
        pressing goes on.

        The stop itself is still sent; only the window is left alone. The same
        rule covers a rare interleaving that predates this package: if a
        concurrent play armed a window while this stop was in flight, that
        window stands rather than being restarted from here.
        """
        now = time.monotonic()
        window_ends_at = self._push_cooldown_until
        self._note_push_transport_problem()
        if now < window_ends_at:
            self._push_cooldown_until = window_ends_at
            _LOGGER.debug(
                "Stop failed on the transport while a push cooldown was "
                "already running; keeping the existing window instead of "
                "restarting it"
            )

    def _stop_would_be_correlated(self, device_id: str) -> bool:
        """Return True if an own fresh play exists for ``device_id``.

        Read-only, no side effects. It takes no request UUID: a caller-supplied
        UUID is ignored by ``async_stop_sound``, its only caller (V-3), so no
        UUID can take part in the answer.

        An own fresh play means: our own cached play UUID exists and has not
        aged past ``SOUND_UUID_MAX_AGE_S``. The play UUID never goes on the
        wire with a stop; every stop carries a fresh request UUID of its own.

        This exists as one predicate because two decisions depend on the same
        answer and must never drift apart: whether the stop may break a
        self-inflicted push cooldown (IRR-CA-STOP-BREAKS-SELF-INFLICTED-COOLDOWN)
        and whether the stop may be held back until the ring of our latest
        accepted play has started (IRR-CA-STOP-NOT-INTO-RING-START). The play
        UUID itself is never spent by a stop (IRR-CA-STOP-KEEPS-CANCEL-KEY).
        """
        cached_uuid = self._sound_request_uuids.get(device_id)
        if cached_uuid is None:
            return False
        return not self._cached_sound_uuid_is_stale(device_id)

    def is_own_sound_request_uuid(self, request_uuid: str) -> bool:
        """Return True if ``request_uuid`` is one of our own sound request IDs.

        Read-only. Used by the push receiver to recognise the acknowledgement
        pushes Nova sends after a Play or Stop Sound: they carry the request
        UUID of that command in ``fcmMetadata.requestUuid`` (measured
        2026-10-17/18, ten rings, H5) and no location report. A set
        ``requestUuid`` alone is NOT the criterion, because locate requests set
        one too (``nbe_execute_action``). Own IDs are play UUIDs and stop UUIDs:
        any play UUID in the cache (aged ones stay cached,
        IRR-CA-STOP-KEEPS-CANCEL-KEY), and every play or stop UUID whose
        listening window in ``RingSessions`` is still open.
        """
        if not request_uuid:
            return False
        return (
            self._ring_sessions().owns(request_uuid)
            or request_uuid in self._sound_request_uuids.values()
        )

    def expects_sound_feedback(self, device_id: str) -> bool:
        """Return True while a sound acknowledgement for ``device_id`` can matter.

        Read-only. True while a play for the device is pending or a play or
        stop listening window in ``RingSessions`` is open. The push receiver
        asks this before it parses a push a second time, so pushes outside
        any window cost nothing extra. Never raises: on a defect it answers
        False, and the push takes its path of today.
        """
        try:
            return self._ring_sessions().expects_feedback(device_id)
        except Exception as err:  # noqa: BLE001 - must never reach the receiver
            _LOGGER.debug(
                "Sound feedback window check failed (%s)", describe_exception(err)
            )
            return False

    @staticmethod
    def _normalize_cancel_key(request_uuid: str | None) -> str | None:
        """Collapse a blank cancel key to ``None``; see ``async_stop_sound``."""
        return (request_uuid or "").strip() or None

    def _ring_sessions(self) -> RingSessions:
        """Return the ring sessions of this coordinator, created on first use.

        Created lazily rather than in ``__init__``, because many tests build
        the coordinator via ``__new__`` and never run ``__init__`` (EE-24).
        In memory only: the sessions decide how long a stop for our own play
        is held back (IRR-CA-STOP-NOT-INTO-RING-START) and which push 3 becomes
        a ring event. A restart or a config-entry reload starts them empty, so
        a stop right after a reload is sent at once and a push 3 for a play
        sent before it yields no event. After :meth:`RingSessions.close` the
        closed instance stays in place, so nothing is recreated during unload.
        """
        sessions: RingSessions | None = getattr(self, "_ring_sessions_store", None)
        if sessions is None:
            sessions = RingSessions(listen_max_s=SOUND_UUID_MAX_AGE_S)
            self._ring_sessions_store = sessions
        return sessions

    def note_sound_feedback(
        self,
        device_id: str,
        request_uuid: str,
        feedback: SoundActionFeedback,
    ) -> bool:
        """Feed one decoded sound acknowledgement; return ``True`` on a ring event.

        Only push 3 (``feedback.executed is True``) for one of our own request
        IDs emits an event, synchronously to the subscribers, before this
        returns. Never raises: the push receiver must not fail on a defect in
        this bookkeeping.
        """
        try:
            return self._ring_sessions().note_feedback(
                device_id, request_uuid, feedback
            )
        except Exception as err:  # noqa: BLE001 - must never reach the receiver
            _LOGGER.warning(
                "Sound acknowledgement could not be processed (%s)",
                describe_exception(err),
            )
            return False

    def subscribe_ring_events(
        self, device_id: str, callback: Callable[[RingEvent], None]
    ) -> Callable[[], None]:
        """Call ``callback`` for each ring event of ``device_id``; return unsubscribe.

        Never raises; on a defect the subscription is a no-op. There is no
        query for a "ringing" state: an event says that a push arrived,
        nothing about the state afterwards (P-1).
        """
        try:
            return self._ring_sessions().subscribe(device_id, callback)
        except Exception as err:  # noqa: BLE001 - entity setup must not fail here
            _LOGGER.warning(
                "Ring events could not be subscribed (%s)", describe_exception(err)
            )
            return lambda: None

    def _tracker_stops(self) -> dict[str, asyncio.Task[StopSoundOutcome]]:
        """Return the shared in-flight tracker stops per device, created lazily."""
        stops: dict[str, asyncio.Task[StopSoundOutcome]] | None = getattr(
            self, "_pending_tracker_stops", None
        )
        if stops is None:
            stops = {}
            self._pending_tracker_stops = stops
        return stops

    async def _async_close_ring_sessions(self) -> None:
        """Release every stop waiting for a ring start; idempotent.

        Runs on unload (``async_shutdown``) and when Home Assistant stops
        (``_async_on_hass_stop``), because a stopping core does not unload
        entries (EE-49). The sessions are closed first, so every wait ends
        with ``CLOSED`` and a timer left behind cannot fire. Then the shared
        stop tasks are cancelled and awaited: a stop still held back ends as
        ``SUPPRESSED`` (never sent), one already on the wire as ``FAILED``
        (it may have left). Every caller returns once its task settled.
        """
        self._ring_sessions().close()
        stops = getattr(self, "_pending_tracker_stops", None)
        tasks = [task for task in (stops or {}).values() if not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def _closed_by_us(self) -> bool:
        """Return True if a cancellation of a stop task came from our own close.

        Only :meth:`_async_close_ring_sessions` cancels a shared stop task
        after closing the sessions; every other cancellation (a core shutdown
        cancelling all tasks, a test) is propagated unchanged. When it is ours,
        the cancellation is withdrawn so the task can report an outcome.
        """
        if not self._ring_sessions().closed:
            return False
        # Only ever called inside the shared stop task, so there is a task.
        cast("asyncio.Task[StopSoundOutcome]", asyncio.current_task()).uncancel()
        return True

    def _stop_takes_phone_route(self, device_id: str) -> bool:
        """Return whether the API sends the stop of ``device_id`` as phone action 5.

        Asked of the API, which picks the route from the reported actions; the
        kind of id does not tell, because a phone with a canonical ID can take
        either route. Test doubles of the API may lack the method.
        """
        check = getattr(self.api, "sound_takes_phone_route", None)
        return callable(check) and check(device_id) is True

    async def _async_hold_stop_until_ring_started(self, device_id: str) -> WaitResult:
        """Hold a stop for our own play back until its ring has started.

        A stop that reaches the tracker around the moment its ring starts can
        leave the tracker silent until its button is pressed
        (IRR-CA-STOP-NOT-INTO-RING-START). The hold reads only the session data
        of the latest accepted own play (``accepted_at``, ``started_at``), never
        an ambiguous one (CA-4), and keeps no state of its own (P-3):

        * push 3 already arrived: wait until ``started_at`` + V-1
          (``STOP_SOUND_DELAY_AFTER_RING_START_S``), or not at all if that has
          passed;
        * no push 3 yet: wait for it, at most until ``accepted_at`` + V-2
          (``STOP_SOUND_RING_START_WAIT_MAX_S``); if it comes, continue until
          ``started_at`` + V-1, also past ``accepted_at`` + V-2;
        * no accepted own play in the listening window: no wait.

        Returns ``STARTED`` when the release follows a confirmed start,
        ``TIMEOUT`` when it follows V-2 or there is nothing to wait for, and
        ``CLOSED`` when the sessions are closed (unload or HA stop); the caller
        must not send then. Called after the readiness gate, so a stop that is
        going to be SUPPRESSED is declined at once instead of after the wait.
        """
        sessions = self._ring_sessions()
        if sessions.closed:
            return WaitResult.CLOSED
        play = sessions.latest_accepted_play(device_id)
        if play is None:
            return WaitResult.TIMEOUT
        started_at = play.started_at
        logged = False
        if started_at is None:
            deadline = play.accepted_at + STOP_SOUND_RING_START_WAIT_MAX_S
            remaining = deadline - sessions.now()
            if remaining <= 0:
                return WaitResult.TIMEOUT
            # INFO, because the user notices it: the ring goes on for this long
            # after the press. No device identifier, as in the can_ring warning.
            _LOGGER.info(
                "Stop Sound deferred until the tracker confirms the ring start "
                "(at most %.1f s): a stop that reaches the tracker while its "
                "ring is starting can leave the tracker unresponsive",
                remaining,
            )
            logged = True
            result = await sessions.async_wait_started(play.play_uuid, deadline)
            if result is not WaitResult.STARTED:
                return result
            started_at = sessions.started_at(play.play_uuid)
            if started_at is None:
                # Forgotten between the event and this step (device removed).
                return WaitResult.TIMEOUT
        remaining = started_at + STOP_SOUND_DELAY_AFTER_RING_START_S - sessions.now()
        if remaining > 0:
            _LOGGER.log(
                logging.DEBUG if logged else logging.INFO,
                "Stop Sound deferred by %.1f s after the confirmed ring start: a "
                "stop that reaches the tracker while its ring is starting can "
                "leave the tracker unresponsive",
                remaining,
            )
            result = await sessions.async_wait_until(
                started_at + STOP_SOUND_DELAY_AFTER_RING_START_S
            )
            if result is WaitResult.CLOSED:
                return result
        return WaitResult.STARTED

    async def async_play_sound(self, device_id: str) -> PlaySoundOutcome:
        """Play sound on a device using the native async API (no executor).

        Guard with can_play_sound(). Only a failed transport starts the push cooldown.

        **IMPORTANT**: This method tracks the request UUID so that Stop Sound can properly
        cancel the specific Play Sound request. Without UUID tracking, sounds may continue
        ringing indefinitely even after pressing Stop.

        Args:
            device_id: The canonical ID of the device.

        Returns:
            A :class:`PlaySoundOutcome`. Three-valued on purpose: ``ACCEPTED``
            (Nova took the command), ``SUPPRESSED`` (declined here by a local
            condition that clears itself, so waiting is the whole remedy) and
            ``FAILED`` (everything else, from a device that cannot ring to a
            server rejection). The dividing line between the latter two is the
            REMEDY, not where the decision was taken; see ``PlaySoundOutcome``
            and IRR-CA-PLAY-REMEDY-SPLIT. The bool this method used to return
            merged all three, so one message had to advise on all of them.
        """
        # ``can_play_sound`` answers "may we send" with a single bool for
        # conditions whose remedies are opposites, so the cause is told
        # apart here. Permanent, hence FAILED: the device reports no
        # complete sound pair; waiting never makes it ring. Transient, hence
        # SUPPRESSED: no device list answers for the sound actions right now
        # (the next list ends that), or a push cooldown is running (it passes
        # within ninety seconds). Reading all of them as SUPPRESSED would tell
        # the owner of a non-ringing tracker to try again in a moment, forever;
        # reading a missing list as a push cooldown would name a cause that
        # does not exist.
        # getattr, like the timestamp store below: some tests build the
        # coordinator via __new__ and never run __init__, and a gate that
        # raises AttributeError before the api call would fail them for a
        # reason that has nothing to do with what they pin.
        caps_by_device = getattr(self, "_device_caps", None) or {}
        caps = caps_by_device.get(device_id)
        can_ring = caps.get("can_ring") if caps else None
        if is_phone_id(device_id) and (
            can_ring is False or (can_ring is not True and self._sound_actions_known())
        ):
            # A phone row without the pair of actions 1 and 5 gets no ring, and a
            # phone the current list does not describe is not guessed at; waiting
            # changes neither.
            _LOGGER.warning(
                "Play Sound was refused: the phone does not report both the ring "
                "and the stop-ring action. Waiting will not change this."
            )
            return PlaySoundOutcome.FAILED
        if can_ring is False:
            # Warning, not debug: the user-facing message for FAILED points at
            # the log as the carrier of the specific cause, and a message that
            # points at a log which says nothing is worse than no message. This
            # branch is reached once per explicit service call, never in a loop.
            #
            # No device identifier of any kind, neither the id (AGENTS.md
            # section 5, "never log ... device IDs") nor the display name, which
            # the same section names as derived identifying information to
            # redact. The coordinate warnings above do carry the display name;
            # this line does not follow them, because it is new and the
            # attribution it would buy is already in the user-facing error, which
            # names the device and appears at the same moment. What the log is
            # for here is the CAUSE, and the cause is device-independent.
            _LOGGER.warning(
                "Play Sound was refused: the device reports it cannot ring "
                "(can_ring is False). Waiting will not change this."
            )
            return PlaySoundOutcome.FAILED
        if not self.can_play_sound(device_id):
            if not self._sound_actions_known():
                _LOGGER.debug(
                    "Suppressing play_sound call: no current device list reports "
                    "the sound actions; the next device list decides"
                )
                return PlaySoundOutcome.SUPPRESSED
            if self.sound_pair_state(device_id) != "complete":
                # The list is there and names no complete pair for this device,
                # but no ``can_ring`` verdict came with it. As above: the cause,
                # no id.
                _LOGGER.warning(
                    "Play Sound was refused: the device does not report a complete "
                    "pair of sound actions. Waiting will not change this."
                )
                return PlaySoundOutcome.FAILED
            _LOGGER.debug(
                "Suppressing play_sound call for %s: push cooldown active",
                device_id,
            )
            return PlaySoundOutcome.SUPPRESSED
        try:
            # Registered before the request, so a push 3 that overtakes the
            # HTTP answer is buffered and replayed by note_play below (CA-2).
            self._ring_sessions().note_play_pending(device_id)
            play = await self.api.async_play_sound(device_id)
            # Taken before any further await, so the stamp stays as close to
            # Nova's acceptance as this process can observe it.
            answered_at = time.monotonic()
            # api.async_play_sound carries two independent facts. ``accepted``
            # answers "did Nova take the command", ``cancel_key`` answers "may
            # the device be ringing", and ``outcome`` names WHO refused. The
            # cause is read from ``outcome`` below and never reconstructed from
            # the presence of a key -- that out-of-band inference is what
            # IRR-CA-SOUND-FAILURE-CLASS removed.
            ok, request_uuid = play.accepted, play.cancel_key
            # Register THIS play with the ring sessions before anything else
            # awaits (EE-47, CA-2): an accepted play arms the stop hold for its
            # own start ID, an ambiguous one (ok=False with a key) can still
            # ring and emit its event but proves no start time, so it never
            # holds a stop back (CA-4, AE-4). A buffered push 3 for this ID is
            # replayed here.
            if request_uuid is not None:
                self._ring_sessions().note_play(
                    device_id, request_uuid, accepted=ok, accepted_at=answered_at
                )
            # Decide whether to (over)write the cached play UUID.
            # api.async_play_sound returns a non-None UUID in exactly the two
            # cases where a ring may be active: (1) the
            # server accepted the command (HTTP 200, ok=True) or (2) post-dispatch
            # ambiguity — a failure at/after the request reached the wire (server
            # disconnect, read timeout, or a transient 5xx that may have been
            # generated before Nova accepted the command; ok=False but the play
            # may have started). It returns None for every failure that provably
            # never rang (pre-dispatch/connection-setup failure OR an explicit
            # rejection such as 401/403). Storing rule: overwrite only on an
            # accepted command (ok=True) or when no key is cached yet. A merely
            # ambiguous result (ok=False with a fresh UUID) must NOT clobber a
            # known-good key for an earlier, possibly still-ringing play. The
            # key is never sent with a stop (every stop carries a fresh UUID);
            # it decides the stop's cooldown exception. With no
            # cached key — or one that has aged past SOUND_UUID_MAX_AGE_S, which
            # the reload filter would discard — the ambiguous UUID is still
            # stored, since it may be the only handle on a current ring. See
            # IRR-CA-CANCEL-KEY-ON-SUCCESS-ONLY.
            #
            # A stop no longer drops the key at all, not even a correlated one
            # (IRR-CA-STOP-KEEPS-CANCEL-KEY), so the only writers left are this
            # store, the reload filter and device removal.
            existing_uuid = self._sound_request_uuids.get(device_id)
            existing_is_stale = (
                existing_uuid is not None
                and self._cached_sound_uuid_is_stale(device_id)
            )
            if request_uuid is not None and (
                ok or existing_uuid is None or existing_is_stale
            ):
                self._sound_request_uuids[device_id] = request_uuid
                # Use getattr for test compatibility (tests may bypass __init__)
                timestamps = getattr(self, "_sound_request_timestamps", None)
                if timestamps is not None:
                    timestamps[device_id] = time.time()
                _LOGGER.debug(
                    "Stored Play Sound UUID for %s: %s", device_id, request_uuid
                )
                await self._async_save_sound_uuids()
            # Only a transport that gave us no usable answer is a push problem.
            # A server rejection (401/403/5xx), a rate limit, a missing local
            # action token and a bug of our own all reached this point as the
            # same False before SoundDispatchOutcome existed, so every one of
            # them armed the 90-second cooldown, flipped the integration to
            # FcmStatus.DEGRADED and made can_play_sound report the button as
            # unavailable -- an outage this integration inflicted on itself over
            # a network that was working, and one that then also suppressed the
            # user's follow-up Stop. See IRR-CA-SOUND-FAILURE-CLASS.
            if play.outcome is SoundDispatchOutcome.TRANSPORT_FAILED:
                self._note_push_transport_problem()
            elif ok:
                # Only an ACCEPTED submission proves the credentials worked.
                # An auth rejection arrives as REJECTED_AUTH, indistinguishable
                # from a read timeout before this contract existed, so clearing
                # the auth-failure state on a failed play erased the very signal
                # an expired sign-in produces. async_stop_sound has always
                # applied this rule and states the reason; the two paths agree.
                self._set_auth_state(failed=False)
            # Negative form, as on the stop path: the safe default of this
            # branch is failure. An ``if/elif`` cascade over the seven members
            # of SoundDispatchOutcome would let a value from outside the enum --
            # a bool from a stale test double, a member added later without
            # visiting this site -- fall through to success. Only ACCEPTED is
            # success, and only it is named here.
            if play.outcome is not SoundDispatchOutcome.ACCEPTED:
                return PlaySoundOutcome.FAILED
            return PlaySoundOutcome.ACCEPTED
        except ConfigEntryAuthFailed as auth_exc:
            self._set_auth_state(
                failed=True, reason=f"Auth failed during play_sound: {auth_exc}"
            )
            try:
                await self.async_request_refresh()
            except Exception:
                pass
            return PlaySoundOutcome.FAILED
        except (TimeoutError, ClientConnectionError, ClientError) as conn_err:
            _LOGGER.warning(
                "Connection failed during play_sound for %s: %s",
                device_id,
                conn_err,
            )
            self.note_error(conn_err, where="async_play_sound", device=device_id)
            self._note_push_transport_problem()
            return PlaySoundOutcome.FAILED
        except Exception as err:
            _LOGGER.error(
                "Unexpected error during play_sound for %s: %s",
                device_id,
                err,
                exc_info=True,
            )
            self.note_error(err, where="async_play_sound", device=device_id)
            # No cooldown here. api.async_play_sound classifies every Exception
            # in band and returns INTERNAL_ERROR instead of raising, so nothing
            # that reaches this handler came from the push transport: what is
            # left is this method's own body around the call, or an api
            # implementation that breaks the Protocol. Blaming the transport for
            # either is the misclassification IRR-CA-SOUND-FAILURE-CLASS stops.
            return PlaySoundOutcome.FAILED

    async def _async_stop_phone_sound(self, device_id: str) -> StopSoundOutcome:
        """Stop the ring of a phone listed without a canonical ID (action 5).

        Device-scoped stop: action 5 silences the phone whatever started the
        ring, so no cancel key is looked up, none is required and the outcome
        of an accepted submission is ``CANCELLED``. The stop is not held
        back (the ring-start hold is a tracker property). Push readiness is
        checked twice. Here globally, with the tracker path's rule for a stop it
        can correlate: a running push cooldown does not block it (a play that
        lost its answer arms that window exactly when the phone may be ringing,
        IRR-CA-STOP-BREAKS-SELF-INFLICTED-COOLDOWN), any other "not ready"
        gives ``SUPPRESSED``, and so does a missing device list, which says
        nothing about the stop action. Then in the API per entry, where a channel
        that is not listening gives ``NOT_SENT`` and thus ``FAILED``.
        """
        if not self._sound_actions_known():
            _LOGGER.debug(
                "Suppressing stop_sound call: no current device list reports "
                "the sound actions; the next device list decides"
            )
            return StopSoundOutcome.SUPPRESSED
        if not self.can_stop_sound(device_id):
            _LOGGER.warning(
                "Stop Sound was refused: the phone does not report the stop-ring "
                "action. Waiting will not change this."
            )
            return StopSoundOutcome.FAILED
        if not self._api_push_ready():
            if time.monotonic() < self._push_cooldown_until:
                _LOGGER.debug(
                    "Push cooldown active for %s, but a phone stop is "
                    "device-scoped: sending it anyway",
                    device_id,
                )
            else:
                _LOGGER.debug(
                    "Suppressing stop_sound call for %s: push not ready", device_id
                )
                return StopSoundOutcome.SUPPRESSED
        try:
            stop_outcome = await self.api.async_stop_sound(device_id, None)
        except ConfigEntryAuthFailed as auth_exc:
            self._set_auth_state(
                failed=True, reason=f"Auth failed during stop_sound: {auth_exc}"
            )
            try:
                await self.async_request_refresh()
            except Exception:
                pass
            return StopSoundOutcome.FAILED
        except (TimeoutError, ClientConnectionError, ClientError) as conn_err:
            _LOGGER.warning(
                "Connection failed during stop_sound for %s (%s)",
                device_id,
                describe_exception(conn_err),
            )
            self.note_error(conn_err, where="async_stop_sound", device=device_id)
            self._note_stop_transport_problem_without_extending()
            return StopSoundOutcome.FAILED
        except Exception as err:
            _LOGGER.error(
                "Unexpected error during stop_sound for %s (%s at %s)",
                device_id,
                describe_exception(err),
                exception_origin(err),
            )
            self.note_error(err, where="async_stop_sound", device=device_id)
            return StopSoundOutcome.FAILED
        if stop_outcome is not SoundDispatchOutcome.ACCEPTED:
            if stop_outcome is SoundDispatchOutcome.TRANSPORT_FAILED:
                self._note_stop_transport_problem_without_extending()
            return StopSoundOutcome.FAILED
        self._set_auth_state(failed=False)
        return StopSoundOutcome.CANCELLED

    async def async_stop_sound(
        self,
        device_id: str,
        request_uuid: str | None = None,
    ) -> StopSoundOutcome:
        """Stop sound on a device using the native async API (no executor).

        **IMPORTANT**: The stop is device-scoped and carries a fresh request UUID
        of its own, generated right before it is sent, as Google's web client
        does. The UUID of the play stays internal: it pairs push 3 of the play
        and decides the cooldown exception and the ring-start hold, but it is
        never sent with a stop. The stop UUID is registered with
        ``RingSessions`` before the request leaves, so its push 3 becomes the
        ``stop_reached_tracker`` event even when it overtakes the HTTP answer.

        Args:
            device_id: The canonical ID of the device.
            request_uuid: Ignored (V-3). Accepted for compatibility with
                callers that still pass a cancel key; a value other than our
                own play UUID is logged on DEBUG. It is never the stop ID.

        Returns:
            A :class:`StopSoundOutcome`: ``CANCELLED`` (Nova accepted the
            device-scoped stop; not a proof of effect, arrival at the tracker
            is reported by the ``stop_reached_tracker`` event),
            ``SUPPRESSED`` (declined here because the push transport is not up
            yet or the integration is unloading, so waiting is the remedy) and
            ``FAILED`` (attempted and unsuccessful, which includes the missing
            action token that never reaches the wire). The two failure states
            split by REMEDY, not by distance travelled; see
            ``StopSoundOutcome``.
        """
        if is_phone_id(device_id):
            return await self._async_stop_phone_sound(device_id)
        # A caller-supplied UUID is not the stop ID (V-3): every stop carries
        # a fresh one, generated in _async_run_tracker_stop. Blank means "no
        # opinion" and is not worth a log line; our own play UUID is not
        # foreign. The value itself is not logged: it is caller input.
        supplied = self._normalize_cancel_key(request_uuid)
        if supplied is not None and supplied != self._sound_request_uuids.get(
            device_id
        ):
            _LOGGER.debug(
                "Request UUID supplied for the Stop Sound of %s ignored: every "
                "stop carries a fresh request UUID",
                device_id,
            )
        # True only while an own fresh play exists for this device. Decided
        # here, ABOVE the readiness gate, because that gate needs the same
        # answer as the ring-start hold; the single definition lives in
        # _stop_would_be_correlated().
        used_own_fresh_key = self._stop_would_be_correlated(device_id)

        # Less strict than can_play_sound(): stopping is harmless but still
        # requires push readiness.
        if not self._api_push_ready():
            # ... with exactly one exception, and it runs OPPOSITE to
            # can_play_sound() and the manual-locate guard above, which treat an
            # active cooldown as the hard block and a merely unconfirmed
            # transport as passable.
            #
            # What the exception tests is narrower than "the transport is
            # fine", and it has to be: while a cooldown runs, _api_push_ready()
            # short-circuits on that cooldown and never asks the transport at
            # all, so the transport state is simply unknown here. The two cases
            # this guard can tell apart are "not ready BECAUSE a window is
            # running" and "not ready for some other reason", and only the
            # first is passable. Claiming it also excludes a genuinely dead
            # transport would be untrue: a transport failure is the ONLY thing
            # that arms this window, so the two overlap by construction.
            #
            # Why the first case is passable at all: a play that reached the
            # wire and lost the answer stores its play UUID and arms the 90 s
            # window in the same breath, so the stop for that play was locked
            # out for the first 90 seconds after it -- which is exactly when a
            # user reaches for the Stop button
            # (IRR-CA-STOP-BREAKS-SELF-INFLICTED-COOLDOWN). Nothing here claims
            # to know how long the ring itself lasts. The window is global
            # while play UUIDs are per device, so "the play that armed it" is
            # the common case, not a proven one. What IS known is that an own
            # fresh play exists for this device, and that is the entire
            # condition.
            #
            # The exception is bound to an own fresh play, so a stop for a
            # device we did not ring recently stays suppressed. It is not free,
            # though, and the price is a changed outcome CLASS: a stop that
            # used to end as SUPPRESSED ("not sent, try again in a moment") now
            # reaches the transport, so it can also end as FAILED, which
            # services.py reports with a different message. That is the honest
            # trade -- an attempt that can actually silence the device, at the
            # cost of a report that names the transport instead of the gate --
            # and it is pinned by a test rather than left implicit.
            #
            # It also cannot feed itself: a broken-through stop that fails on
            # the transport leaves the window exactly where it was, see
            # _note_stop_transport_problem_without_extending().
            if used_own_fresh_key and time.monotonic() < self._push_cooldown_until:
                _LOGGER.debug(
                    "Push cooldown active for %s, but an own fresh play exists "
                    "for it: sending the stop anyway",
                    device_id,
                )
            else:
                _LOGGER.debug(
                    "Suppressing stop_sound call for %s: push not ready", device_id
                )
                # A suppressed stop is a stop that was never sent, so it is a
                # failure and must reach the service layer as one -- but as its
                # own kind: nothing left this machine, and the condition clears
                # itself.
                return StopSoundOutcome.SUPPRESSED

        # Two stops of one device put ONE stop on the wire (R-7): every caller
        # after the readiness gate joins the in-flight stop of its device, and
        # every caller, the first included, waits on it through
        # ``asyncio.shield``. Cancelling one caller (a service call that gave
        # up) therefore never cancels the stop the others wait for (CA-3). The
        # task is a plain loop task held here and settled by
        # ``_async_close_ring_sessions``; a joining caller does not start a
        # second stop, the shared outcome is its outcome.
        stops = self._tracker_stops()
        task = stops.get(device_id)
        if task is None:
            task = asyncio.get_running_loop().create_task(
                self._async_run_tracker_stop(device_id, used_own_fresh_key),
                name="googlefindmy_tracker_stop_sound",
            )
            stops[device_id] = task

            def _forget(_done: asyncio.Task[StopSoundOutcome]) -> None:
                # A device has at most one entry: it is created only while
                # none exists and removed only here, so it is this task.
                stops.pop(device_id, None)

            task.add_done_callback(_forget)
        else:
            _LOGGER.debug(
                "Stop Sound for %s joins the stop already in progress", device_id
            )
        return await asyncio.shield(task)

    async def _async_run_tracker_stop(
        self,
        device_id: str,
        used_own_fresh_key: bool,
    ) -> StopSoundOutcome:
        """Hold for the ring start, then send one tracker stop with a fresh UUID.

        Runs as the shared stop task of ``async_stop_sound`` after its
        readiness gate. ``used_own_fresh_key`` is the answer of
        ``_stop_would_be_correlated``: an own fresh play exists, so the stop
        is held until its ring has started. A stop on the phone route is not
        held (the route is asked once, before the hold): the hold protects a tracker from a stop during its ring start,
        and nothing shows that a phone confirms a ring start, so the phone
        would ring on for the whole upper bound of the wait.

        The stop UUID is generated right before the send and registered with
        ``RingSessions`` first (AE-6), so a push 3 for it that arrives before
        the HTTP answer is still recognised. The play UUID is never sent with
        a stop; it stays cached (IRR-CA-STOP-KEEPS-CANCEL-KEY) to pair the
        pushes of the play.
        """
        if used_own_fresh_key and not self._stop_takes_phone_route(device_id):
            try:
                hold = await self._async_hold_stop_until_ring_started(device_id)
            except asyncio.CancelledError:
                if not self._closed_by_us():
                    raise
                hold = WaitResult.CLOSED
            if hold is WaitResult.CLOSED:
                # Unload or HA stop while held back: nothing left this machine,
                # and the remedy is to try again once the entry is back (AE-8).
                _LOGGER.debug(
                    "Stop Sound for %s not sent: the integration is unloading",
                    device_id,
                )
                return StopSoundOutcome.SUPPRESSED

        try:
            # Generated and registered right before the send, after the hold:
            # the listening window of the stop starts when it actually leaves.
            stop_uuid = generate_random_uuid()
            self._ring_sessions().note_stop_sent(device_id, stop_uuid)
            stop_outcome = await self.api.async_stop_sound(device_id, stop_uuid)
            # Same rule as on the play path above. The outer test stays in its
            # negative form on purpose and is the single exception to the
            # positive-list discipline: the safe default of THIS branch is
            # FAILED, so an outcome nobody anticipated must fall through to it
            # rather than be waved past. The cooldown inside it keeps the
            # positive form, because there the safe default is to do nothing.
            if stop_outcome is not SoundDispatchOutcome.ACCEPTED:
                if stop_outcome is SoundDispatchOutcome.TRANSPORT_FAILED:
                    self._note_stop_transport_problem_without_extending()
                # No credential proof on any non-accepted path: an auth
                # rejection arrives as REJECTED_AUTH, and clearing the
                # auth-failure state here would erase the very signal an expired
                # sign-in produces.
                return StopSoundOutcome.FAILED
            # An accepted submission, and only that, proves credentials worked.
            self._set_auth_state(failed=False)
            # Every accepted tracker stop is CANCELLED (V-4): it is
            # device-scoped and carries its own fresh UUID, so it does not
            # depend on which play started the ring or how old that play is.
            # HTTP 200 means Nova took the stop, not that the tracker executed
            # it; arrival at the tracker is the stop_reached_tracker event.
            return StopSoundOutcome.CANCELLED
        except asyncio.CancelledError:
            if not self._closed_by_us():
                raise
            # Cancelled by unload or HA stop while on the wire: the request may
            # have reached Nova, so this is not SUPPRESSED ("not sent").
            _LOGGER.debug(
                "Stop Sound for %s cancelled on the wire: the integration is unloading",
                device_id,
            )
            return StopSoundOutcome.FAILED
        except ConfigEntryAuthFailed as auth_exc:
            self._set_auth_state(
                failed=True, reason=f"Auth failed during stop_sound: {auth_exc}"
            )
            try:
                await self.async_request_refresh()
            except Exception:
                pass
            return StopSoundOutcome.FAILED
        except (TimeoutError, ClientConnectionError, ClientError) as conn_err:
            _LOGGER.warning(
                "Connection failed during stop_sound for %s: %s",
                device_id,
                conn_err,
            )
            self.note_error(conn_err, where="async_stop_sound", device=device_id)
            self._note_stop_transport_problem_without_extending()
            return StopSoundOutcome.FAILED
        except Exception as err:
            _LOGGER.error(
                "Unexpected error during stop_sound for %s: %s",
                device_id,
                err,
                exc_info=True,
            )
            self.note_error(err, where="async_stop_sound", device=device_id)
            # No cooldown, for the reason spelled out on the play path:
            # api.async_stop_sound returns INTERNAL_ERROR for every unexpected
            # Exception instead of raising, so this handler only ever sees a
            # failure of our own bookkeeping around the call.
            return StopSoundOutcome.FAILED
