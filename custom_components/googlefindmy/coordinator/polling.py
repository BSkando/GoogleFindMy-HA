# custom_components/googlefindmy/coordinator/polling.py
"""Polling operations for GoogleFindMyCoordinator.

This module contains polling-related methods extracted from main.py.

Methods moved here:
- _set_api_status: Update API polling status
- _set_fcm_status: Update FCM push transport status
- api_status: StatusSnapshot property for API health
- fcm_status: StatusSnapshot property for push transport health
- is_fcm_connected: Convenience boolean for push availability
- consecutive_timeouts: Number of consecutive poll timeouts
- last_poll_result: Last recorded poll result
- _is_on_hass_loop: Check if on HA event loop
- _run_on_hass_loop: Schedule callable on HA loop
- _dispatch_async_request_refresh: Safe refresh dispatch
- _schedule_short_retry: Coalesced short retry scheduling
- _handle_dr_event: Handle device registry changes
- _compute_type_cooldown_seconds: Server-aware cooldown duration
- _apply_report_type_cooldown: Apply per-device poll cooldown
- is_polling: Property for current polling state
- get_fcm_acquire_duration_seconds: Duration to acquire FCM
- get_last_poll_duration_seconds: Duration of last poll cycle
- _is_fcm_ready_soft: Check if push transport appears ready
- _note_fcm_deferral: Escalation timeline for FCM not ready
- _clear_fcm_deferral: Clear escalation on FCM ready
- _get_predicted_poll_times: Predict the next unrequested report of each tracker
- _note_push_transport_problem: Enter cooldown after push failure
- force_poll_due: Force next poll immediately
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import math
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from statistics import mean, stdev
from typing import Any, NamedTuple, TypeVar

from homeassistant.config_entries import ConfigEntryAuthFailed
from homeassistant.core import Event
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.update_coordinator import UpdateFailed

from .._reauth_reason import ReauthReasonCode
from ..Auth.fcm_receiver_ha import CRASH_LOOP_FATAL_PREFIX
from ..Auth.log_safety import describe_exception
from ..const import (
    DEVICE_LIST_POLL_INTERVAL,
    DOMAIN,
    ISSUE_OWNER_KEY_VERSION_LOGIN_KEY,
    ISSUE_OWNER_KEY_VERSION_REPORT_KEY,
    ISSUE_OWNER_KEY_VERSION_VAULT_KEY,
    POLL_DEVICE_OUTER_TIMEOUT_S,
    owner_key_version_issue_id,
    sound_buttons_removed_signal,
)
from ..ha_typing import callback
from ..NovaApi.ExecuteAction.LocateTracker.decrypt_locations import (
    DecryptionError,
    OwnerKeyLookupTransientError,
    OwnerKeyVersionUnavailableError,
    OwnReportIdentityMismatchError,
    SharedKeyMissingError,
    StaleOwnerKeyError,
    is_real_location_record,
)
from ..NovaApi.ExecuteAction.LocateTracker.location_request import (
    LocationRequestNotAcceptedError,
)
from ..NovaApi.nova_request import (
    NovaAuthError,
    NovaAuthPermanentError,
    is_credential_rejection,
)
from ..phone_identity import is_phone_id
from ..ProtoDecoders import decoder
from ..sound_pair import plan_sound_button_misses
from ..SpotApi.GetEidInfoForE2eeDevices.get_eid_info_request import (
    SpotApiEmptyResponseError,
)
from ..SpotApi.GetEidInfoForE2eeDevices.get_owner_key import (
    begin_owner_key_poll_cycle,
    consume_resolved_owner_key_versions,
    forget_owner_key_version_gaps,
    open_owner_key_version_gaps,
    retain_owner_key_version_gaps,
)
from ..SpotApi.spot_request import SpotAuthPermanentError
from ._mixin_typing import _MixinBase
from .helpers.cache import (
    carry_reused_accuracy,
    strip_transient_keys,
    substitute_zone_accuracy,
)
from .helpers.cache import sanitize_decoder_row as _sanitize_decoder_row
from .helpers.locate_clock import (
    ensure_locate_counts,
    ensure_locate_stamps,
    stamp_on_dispatch,
)
from .helpers.poll_schedule import (
    REQUEST_SKIPPED_FLOOR,
    PollCandidate,
    RequestSkipped,
    advance_anchor,
    finite_or_none,
    next_wake_at,
    order_due_devices,
)
from .helpers.registry import STALE_REMOVAL_REQUIRED_MISSES, stale_list_skip_reason
from .helpers.stats import ApiStatus, CryptoStatus, FcmStatus, StatusSnapshot
from .helpers.subentry import normalize_epoch_seconds as _normalize_epoch_seconds
from .helpers.update import (
    calculate_presence_ttl as _calculate_presence_ttl_impl,
)
from .helpers.update import (
    filter_and_dedupe_devices as _filter_and_dedupe_impl,
)
from .helpers.update import (
    is_fatal_fcm_auth_error as _is_fatal_fcm_auth_error_impl,
)
from .helpers.update import (
    normalize_device_list_payload as _normalize_device_list_impl,
)
from .helpers.update import (
    should_defer_empty_list as _should_defer_empty_list_impl,
)

_T = TypeVar("_T")


def _latest(*stamps: Any) -> float | None:
    """Return the latest finite stamp, or ``None`` without one."""
    finite = [value for value in map(finite_or_none, stamps) if value is not None]
    return max(finite) if finite else None


_LOGGER = logging.getLogger(__name__)

# How far a tracker's schedule hold must move later during a poll cycle before
# the cycle skips the tracker at its turn. A predicted report block is computed
# from two clocks and differs by microseconds between two readings; real moves
# (a raised interval, an anchor moved by a report) are seconds or more.
_HOLD_MOVE_TOLERANCE_S = 1.0


# Iter-14 (Codex follow-up): re-auth-escalation classification SSOT.
# The FCM receiver's ``_fatal_errors`` map is a shared channel: it carries
# both classic auth fatals (401/404 with credentials issues, raise
# ``ConfigEntryAuthFailed`` immediately or after _FCM_ERROR_RETRY_THRESHOLD
# cycles) and supervisor-level "short-run crash loop" fatals (poison
# message defense; user must reload / regenerate credentials per the
# repair issue, NOT re-authenticate). Without this classification the
# crash-loop fatal would be reclassified as an auth fatal after 3 cycles
# and push users into HA's re-auth flow. Keep this as a free function so
# branch-coverage tests can pin the classification contract without
# spinning up the full update coroutine.
_FCM_FATAL_CLASS_CRASH_LOOP_EXCLUDED = "crash_loop_excluded"
_FCM_FATAL_CLASS_AUTH_IMMEDIATE = "auth_immediate"
_FCM_FATAL_CLASS_AUTH_AFTER_THRESHOLD = "auth_after_threshold"


def _classify_fcm_fatal(fatal_error: str) -> str:
    """Classify a non-empty FCM fatal error for the re-auth escalation.

    Returns one of:
      - ``_FCM_FATAL_CLASS_CRASH_LOOP_EXCLUDED``: supervisor-level
        short-run cap; excluded from re-auth (repair issue carries the
        user-visible guidance).
      - ``_FCM_FATAL_CLASS_AUTH_IMMEDIATE``: classic auth fatal that
        should raise ``ConfigEntryAuthFailed`` immediately.
      - ``_FCM_FATAL_CLASS_AUTH_AFTER_THRESHOLD``: unclassified non-cap
        fatal; count and escalate after _FCM_ERROR_RETRY_THRESHOLD
        consecutive update cycles.
    """
    if fatal_error.startswith(CRASH_LOOP_FATAL_PREFIX):
        return _FCM_FATAL_CLASS_CRASH_LOOP_EXCLUDED
    if _is_fatal_fcm_auth_error_impl(fatal_error):
        return _FCM_FATAL_CLASS_AUTH_IMMEDIATE
    return _FCM_FATAL_CLASS_AUTH_AFTER_THRESHOLD


# Cooldown constants for crowdsourced reports
_COOLDOWN_MIN_IN_ALL_AREAS_S = 10 * 60  # 10 minutes
_COOLDOWN_MIN_HIGH_TRAFFIC_S = 5 * 60  # 5 minutes

# Accept an empty device list only on the 2nd consecutive result (defers once)
_EMPTY_LIST_QUORUM = 2

# A device counts as silent once this many consecutive polls returned no
# location data; only then is it reported at INFO, once, together with a single
# INFO record when it answers again (Home Assistant quality-scale rule
# ``log-when-unavailable``). A lower value floods the log for BLE tags at the
# edge of reporter coverage: measured on a live instance over three days, one
# tag alternated between empty results and locations 688 times, and only two of
# those empty runs reached a length of three (568 had length one, 118 length
# two). With a quorum of one, that tag alone would have produced about 1,375
# INFO records instead of four.
_EMPTY_LOCATION_QUORUM = 3

# Maximum number of transient auth failures before triggering re-auth
_MAX_TRANSIENT_AUTH_FAILURES = 3

# Maximum consecutive stale/missing shared-key decryption failures before
# escalating to a reauth flow. Gives the in-decrypt self-heal (force_refresh /
# blind refresh) a chance first; only a persistently un-decryptable shared key
# escalates to ConfigEntryAuthFailed.
_MAX_DECRYPT_FAILURES = 3

# Cooldown between decrypt-triggered reauth escalations (seconds). Once the reauth
# flow is open, the un-fixable condition persists every cycle; this prevents
# re-firing the escalation on each poll until the user supplies a fresh bundle.
_DECRYPT_REAUTH_COOLDOWN_S = 6 * 3600

# FCM error retry threshold before triggering re-auth
_FCM_ERROR_RETRY_THRESHOLD = 3

# Timeout for FCM not ready before forcing poll (seconds)
_PUSH_NOT_READY_TIMEOUT_S = 15

# Predictive polling buffer to avoid requesting data before it is available server-side
_PREDICTION_BUFFER_S = 45


class _LatestPollVerdicts(NamedTuple):
    """The latest automatic answer of every tracker that may be asked now.

    ``every_refused``: each of them was refused (rejected or not accepted) at
    its latest request. ``rejected`` and ``not_accepted`` count them.
    ``decrypted``: at least one of them decrypted a location at its latest
    request.
    """

    every_refused: bool
    rejected: int
    not_accepted: int
    decrypted: bool


class PollingOperations(_MixinBase):
    """Polling operations mixin for GoogleFindMyCoordinator.

    This class contains methods that manage the polling lifecycle,
    including status tracking and event loop helpers.
    """

    # Attribute declarations for mypy (actual values set in GoogleFindMyCoordinator.__init__)
    _push_ready_memo: bool | None
    _last_poll_result: str | None
    _api_status_state: str
    _api_status_reason: str | None
    _api_status_changed_at: float | None
    _fcm_status_state: str
    _fcm_status_reason: str | None
    _fcm_status_changed_at: float | None
    _crypto_status_state: str
    _crypto_status_reason: str | None
    _crypto_status_changed_at: float | None
    _force_device_list_reason: str | None
    _short_retry_cancel: Callable[[], None] | None
    _poll_cycle_task: asyncio.Task[None] | None
    _poll_cycle_teardown: bool
    _fcm_error_count: int
    _fcm_last_error: str | None
    _last_transient_auth_error: str | None
    _is_polling: bool
    _startup_complete: bool

    def _set_api_status(self, status: str, *, reason: str | None = None) -> None:
        """Update the API polling status and notify listeners if it changed."""
        if status == self._api_status_state and reason == self._api_status_reason:
            return

        self._api_status_state = status
        self._api_status_reason = reason
        self._api_status_changed_at = time.time()

        try:
            self.async_set_updated_data(self.data)
        except Exception:
            # Fallback for very early startup when listeners are not ready yet.
            pass

    def _set_fcm_status(self, status: str, *, reason: str | None = None) -> None:
        """Update the push transport status while avoiding noisy churn."""
        if status == self._fcm_status_state and reason == self._fcm_status_reason:
            return

        self._fcm_status_state = status
        self._fcm_status_reason = reason
        self._fcm_status_changed_at = time.time()

        try:
            self.async_set_updated_data(self.data)
        except Exception:
            pass

    def _set_crypto_status(self, status: str, *, reason: str | None = None) -> None:
        """Update the location-decryption status while avoiding noisy churn.

        Mirrors ``_set_fcm_status`` exactly. This is the single writer for the
        diagnostic encryption-key sensor: failure states come from
        ``note_decrypt_failure`` (one mapping for poll, push and manual locate),
        the ``OK`` state from a decrypt-clean poll cycle or a proven
        background-push decrypt (``note_background_decrypt_success``, account-wide
        states only). Keeping one writer
        guarantees the sensor never diverges from the reauth escalation.
        """
        if status == self._crypto_status_state and reason == self._crypto_status_reason:
            return

        self._crypto_status_state = status
        self._crypto_status_reason = reason
        self._crypto_status_changed_at = time.time()

        try:
            self.async_set_updated_data(self.data)
        except Exception:
            pass

    @property
    def api_status(self) -> StatusSnapshot:
        """Return a snapshot describing the current API polling health."""
        return StatusSnapshot(
            state=self._api_status_state,
            reason=self._api_status_reason,
            changed_at=self._api_status_changed_at,
        )

    @property
    def fcm_status(self) -> StatusSnapshot:
        """Return a snapshot describing the current push transport health."""
        return StatusSnapshot(
            state=self._fcm_status_state,
            reason=self._fcm_status_reason,
            changed_at=self._fcm_status_changed_at,
        )

    @property
    def crypto_status(self) -> StatusSnapshot:
        """Return a snapshot describing end-to-end location decryption health."""
        return StatusSnapshot(
            state=self._crypto_status_state,
            reason=self._crypto_status_reason,
            changed_at=self._crypto_status_changed_at,
        )

    @property
    def is_fcm_connected(self) -> bool:
        """Convenience boolean for entities relying on push transport availability."""
        return self._fcm_status_state == FcmStatus.CONNECTED

    def _note_empty_location_result(self, dev_id: str, dev_name: str) -> None:
        """Log an empty location result and report a silent device once.

        Every empty result logs at DEBUG with the device name. The poll that
        completes ``_EMPTY_LOCATION_QUORUM`` consecutive empty results adds one
        INFO record that names the device by its id only: the poll loop repeats
        unattended, so the display name stays at DEBUG (AGENTS.md section 5 (b)).
        Only logging state lives here; the auth and cycle bookkeeping of the
        caller is untouched.
        """
        _LOGGER.debug("No location data returned for %s", dev_name)
        streaks = getattr(self, "_empty_location_streak", None)
        if streaks is None:
            # Coordinators built via __new__ in tests skip __init__.
            streaks = self._empty_location_streak = {}
        streak = streaks.get(dev_id, 0) + 1
        streaks[dev_id] = streak
        if streak == _EMPTY_LOCATION_QUORUM:
            _LOGGER.info(
                "Device %s returned no location data in %d consecutive polls",
                dev_id,
                streak,
            )

    def _note_missing_location_data(self, dev_id: str, dev_name: str) -> None:
        """Log an answer without coordinates or semantic name, once at INFO.

        A tracker out of reach (for example with a flat battery) answers every
        poll with metadata only. That is not a fault, so the first such answer
        logs at INFO by the device id only and every further one at DEBUG,
        until an answer of the poll cycle carries a location again and
        ``_clear_missing_location_data`` runs (log-when-unavailable). A
        location from a push or a manual locate does not reset it. The
        display name stays at DEBUG (AGENTS.md section 5 (b)).
        """
        noted = getattr(self, "_missing_location_data_noted", None)
        if noted is None:
            # Coordinators built via __new__ in tests skip __init__.
            noted = self._missing_location_data_noted = set()
        if dev_id in noted:
            _LOGGER.debug(
                "No location data (coordinates or semantic name) available for %s in this update.",
                dev_id,
            )
        else:
            noted.add(dev_id)
            _LOGGER.info(
                "No location data (coordinates or semantic name) available for %s in this update.",
                dev_id,
            )
        _LOGGER.debug("Device %s is named %s", dev_id, dev_name)

    def _clear_missing_location_data(self, dev_id: str) -> None:
        """Forget the INFO record of ``_note_missing_location_data`` for a device."""
        noted = getattr(self, "_missing_location_data_noted", None)
        if noted is not None:
            noted.discard(dev_id)

    def _note_location_content(self, dev_id: str, dev_name: str) -> None:
        """Clear the silence streak and report the recovery of a silent device.

        Logs one INFO record (id only) when the device had been reported silent
        by ``_note_empty_location_result``; a streak below the quorum is cleared
        without any record at INFO.
        """
        streaks = getattr(self, "_empty_location_streak", None)
        if not streaks:
            return
        streak = streaks.pop(dev_id, 0)
        if streak >= _EMPTY_LOCATION_QUORUM:
            _LOGGER.info(
                "Device %s is returning location data again after %d empty polls",
                dev_id,
                streak,
            )
            _LOGGER.debug("Location data is back for %s", dev_name)

    def _log_idle_poll_diagnostics(
        self, dev_id: str, dev_name: str, *, source: str
    ) -> None:
        """Emit a single DEBUG line per device per cycle to tell an expected
        idle poll (no reporter in range to relay a BLE tag's location) apart
        from a possible FCM transport fault.

        Only rendered at DEBUG level, so this stays silent during normal
        operation and adds no WARNING/INFO noise. ``source`` distinguishes the
        inner empty result (``empty-result``) from the outer poll-guard timeout
        (``outer-timeout``) and from a request that was never accepted
        (``not-accepted``).

        The rendered line still opens with "Idle poll", which for the third
        source is the very conflation this diagnostic is meant to help take
        apart. Left as it is on purpose: four assertions in
        ``tests/test_poll_timeout_hardening.py`` match on that exact prefix, so
        renaming it is a change with its own blast radius and does not belong to
        the step that merely adds the source. ``source`` disambiguates it in the
        meantime.
        """
        if not _LOGGER.isEnabledFor(logging.DEBUG):
            return
        now = time.time()
        cached = self._device_location_data.get(dev_id) or {}
        last_seen = cached.get("last_seen")
        try:
            report_age = f"{now - float(last_seen):.0f}s" if last_seen else "never"
        except (TypeError, ValueError):
            report_age = "unknown"
        changed_at = self._fcm_status_changed_at
        fcm_age = f"{now - changed_at:.0f}s" if changed_at else "unknown"
        _LOGGER.debug(
            "Idle poll for %s (%s): last report %s ago, FCM status %s for %s",
            dev_name,
            source,
            report_age,
            self._fcm_status_state,
            fcm_age,
        )

    @property
    def consecutive_timeouts(self) -> int:
        """Return the number of consecutive poll timeouts."""
        return self._consecutive_timeouts

    @property
    def last_poll_result(self) -> str | None:
        """Return the last recorded poll result ("success"/"failed")."""
        return self._last_poll_result

    def note_decrypt_failure(
        self, *, stale: bool, error: Exception, device: str | None = None
    ) -> bool:
        """Record a location-decryption failure and decide whether to escalate.

        Single entry point shared by the poll path and the FCM push path so a
        push-only setup escalates identically (no second, divergent code path).

        A stale/incompatible or missing shared key is an auth-fatal condition: the
        bundle can no longer decrypt the server-side owner key, so every location
        report fails. Home Assistant cannot refresh the shared key itself (it is
        derived from the user's lock-screen knowledge factor via the interactive
        browser flow), so the only correct automatic action is to open the reauth
        flow and let the user supply a fresh secrets.json.

        Args:
            stale: True for a per-tracker ``StaleOwnerKeyError`` (owner-key version
                mismatch). Such failures are NOT account-wide and must not drive
                the account-wide reauth counter -- an account reauth would not fix a
                single outdated tracker.
            error: The decryption error, kept for diagnostics/logging. An
                ``OwnerKeyVersionUnavailableError`` (owner-key version gap,
                issue #246) is classified from the error itself: it sets
                ``owner_key_version_unavailable`` and never touches the
                account-wide counter, whatever ``stale`` says.
            device: Optional device name for log context.

        Returns:
            True if the caller should escalate to ``ConfigEntryAuthFailed`` now
            (account-wide shared-key failure persisted past the threshold and the
            cooldown allows a fresh escalation); False otherwise.
        """
        self._last_decrypt_error = f"{type(error).__name__}: {error}"
        # The failed attempt may have ended an older gap of this tracker.
        self._delete_resolved_owner_key_version_issues()

        if isinstance(error, OwnerKeyVersionUnavailableError):
            # Owner-key version gap (issue #246): the tracker needs a newer
            # owner-key version than Spot serves and the bundle holds. A fresh
            # account reauth cannot be proven to help, and the gap can persist,
            # so it must never drive the account-wide reauth counter. The
            # message carries numbers only (no keys, blobs or account names).
            self._set_crypto_status(CryptoStatus.OWNER_KEY_VERSION_UNAVAILABLE)
            # The record repeats every poll while the gap lasts, so the device
            # name stays at DEBUG (unattended-record rule); WARNING has numbers.
            _LOGGER.debug("Owner key version gap on tracker %s", device or "?")
            _LOGGER.warning(
                "A tracker needs owner key version %s, but Spot serves version "
                "%s and the secrets bundle holds %d version(s); remedy: %s. "
                "Other devices are unaffected.",
                error.required_version,
                error.current_version,
                len(error.bundle_versions),
                error.remedy,
            )
            self._create_owner_key_version_issue(error)
            return False

        if stale:
            # Per-tracker outdated owner key: log per occurrence, do not touch the
            # account-wide counter, never escalate to reauth here. The full
            # user-facing repair issue is added with the diagnostic sensor work.
            self._set_crypto_status(CryptoStatus.TRACKER_KEY_OUTDATED)
            _LOGGER.warning(
                "Tracker %s is encrypted with an outdated owner key version (%s); "
                "remove and re-pair this tracker. Other devices are unaffected.",
                device or "?",
                type(error).__name__,
            )
            return False

        # Account-wide shared-key failure: map the concrete error to the
        # diagnostic state from the SAME signal that drives the escalation below
        # (D6, single source -- no second, divergent state for the sensor).
        self._set_crypto_status(
            CryptoStatus.SHARED_KEY_MISSING
            if isinstance(error, SharedKeyMissingError)
            else CryptoStatus.SHARED_KEY_INVALID
        )

        self._consecutive_decrypt_failures += 1
        if self._consecutive_decrypt_failures < _MAX_DECRYPT_FAILURES:
            # Below threshold: give the in-decrypt self-heal (force_refresh / blind
            # refresh) another cycle before escalating to reauth.
            _LOGGER.warning(
                "Location decryption failed for %s (%d/%d): %s. Will retry on the "
                "next cycle before any re-authentication.",
                device or "?",
                self._consecutive_decrypt_failures,
                _MAX_DECRYPT_FAILURES,
                error,
            )
            return False

        now = self._monotonic()
        last = self._last_decrypt_reauth_monotonic
        if last is not None and (now - last) < _DECRYPT_REAUTH_COOLDOWN_S:
            # A previous escalation exists and is still cooling down: keep logging
            # but do not re-fire the reauth flow on every poll cycle. The first
            # escalation (last is None) never enters this branch, so it can never
            # be suppressed by the host's process uptime.
            _LOGGER.debug(
                "Decryption still failing for %s but reauth escalation is in "
                "cooldown (%.0fs since last).",
                device or "?",
                now - last,
            )
            return False

        self._last_decrypt_reauth_monotonic = now
        self._consecutive_decrypt_failures = 0
        self._set_auth_state(
            failed=True,
            reason=(
                "Location decryption keeps failing; the shared key is stale and a "
                "fresh secrets.json (re-authentication) is required"
            ),
        )
        _LOGGER.error(
            "Location decryption failed %d times in a row (%s); escalating to "
            "re-authentication. A fresh secrets.json is required.",
            _MAX_DECRYPT_FAILURES,
            error,
        )
        return True

    @staticmethod
    def _is_device_local_decrypt_failure(error: DecryptionError | None) -> bool:
        """True ONLY for the one provably device-local class: own reports all rejected.

        Fail-SAFE discriminator: a sibling decrypting proves the account keys are
        healthy, so a device whose OWN server reports all fail authentication
        (``OwnReportIdentityMismatchError`` -- cause not measured; unconfirmed
        examples are a phone powered off for days or a re-paired device) is
        device-local.

        EVERY other ``DecryptionError`` defaults to the account-wide reauth path:
        the explicit shared-key subclasses (``SharedKeyMissingError`` /
        ``SharedKeyMismatchError``) AND a plain ``DecryptionError`` from the
        identity-key derivation path ("Identity key decryption failed.") -- the
        owner/shared key feeding that derivation is account-wide, and a sibling
        decrypting from cached owner/EIK material cannot refute it. Defaulting an
        unrecognised failure to "account-wide / escalate" rather than "device-local
        / suppress" means a NEW raise-site fails safe instead of stranding a broken
        device without a reauth prompt (the Codex finding class). Single
        discriminator for both the cycle-error capture priority and the escalation
        gate so the two cannot drift apart.
        """
        return isinstance(error, OwnReportIdentityMismatchError)

    @classmethod
    def _prefer_account_wide_decrypt_error(
        cls,
        current: DecryptionError | None,
        candidate: DecryptionError,
    ) -> DecryptionError:
        """Pick the cycle's representative decrypt error, account-wide first.

        A single cycle can mix a device-local own-report failure (a phone powered
        off for days) with an account-wide failure on another device (a shared-key
        subclass, or a plain identity-key derivation failure). The verdict
        downgrades only the device-local case on sibling success, so the
        representative error must be the account-wide one whenever present.
        Otherwise an earlier-polled offline device would mask a genuine account-wide
        failure and suppress the reauth the user actually needs. Keeps the first
        error of equal severity (stable, order-independent for same-class errors).
        """
        if current is None:
            return candidate
        if cls._is_device_local_decrypt_failure(
            current
        ) and not cls._is_device_local_decrypt_failure(candidate):
            return candidate
        return current

    def _decrypt_failure_is_account_wide(
        self,
        cycle_decrypt_error: DecryptionError | None,
        cycle_had_successful_decrypt: bool,
        sibling_decrypted: bool = False,
    ) -> bool:
        """Does a cycle's decrypt failure implicate the account-wide shared key?

        Single source of truth shared by the escalation verdict
        (:meth:`_resolve_cycle_decrypt_outcome`) and the cycle-failure
        reconciliation (:meth:`_finalize_cycle_decrypt_state`) so the "escalate to
        reauth" decision and the "mark the coordinator update failed" decision
        cannot drift apart.

        - No decrypt error at all -> not account-wide.
        - Not a single device decrypted this cycle -> account-wide by the absence of
          any positive proof the shared key still works.
        - A sibling decrypted, so positive proof dominates, but it refutes ONLY the
          device-local own-report class (:meth:`_is_device_local_decrypt_failure`):
          ``OwnReportIdentityMismatchError`` (unconfirmed example: a phone powered
          off for days). The
          shared-key subclasses AND a plain identity-key derivation failure remain
          account-wide -- a sibling decrypting from cached owner/EIK material cannot
          refute them, so they keep their reauth prompt (the Codex finding class).
        - ``sibling_decrypted``: a tracker that may be asked decrypted at its
          latest request in an earlier cycle (``_book_latest_poll_verdicts``).
          A wake-up often asks one tracker, so the sibling's proof is no longer
          in the same cycle; it refutes the same device-local class and no
          other.
        """
        if cycle_decrypt_error is None:
            return False
        if not isinstance(cycle_decrypt_error, DecryptionError):
            # A transient owner-key lookup miss (OwnerKeyLookupTransientError, base
            # Exception, NOT a DecryptionError) is never an account-wide credential
            # failure. Option B already keeps it out of the per-device
            # ``except DecryptionError`` blocks; this is the defense-in-depth guard
            # so the shared discriminator never drives a transient miss into reauth.
            return False
        if isinstance(cycle_decrypt_error, OwnerKeyVersionUnavailableError):
            # An owner-key version gap (issue #246) is per tracker and may be
            # permanent; a reauth cannot be proven to fix it. Never account-wide.
            return False
        if not (cycle_had_successful_decrypt or sibling_decrypted):
            return True
        return not self._is_device_local_decrypt_failure(cycle_decrypt_error)

    def _resolve_cycle_decrypt_outcome(
        self,
        *,
        cycle_decrypt_error: DecryptionError | None,
        cycle_had_successful_decrypt: bool,
        cycle_had_stale_key: bool,
        cycle_had_owner_key_version_gap: bool = False,
        sibling_decrypted: bool = False,
    ) -> bool:
        """Resolve a poll cycle's decrypt verdict and return whether to escalate.

        Performs the post-loop crypto-sensor and reauth-budget side effects and
        returns ``True`` iff the caller must escalate to ``ConfigEntryAuthFailed``.

        Positive proof dominates (D7), but ONLY for the device-local own-report
        class: if ANY device produced an authenticated coordinate this cycle
        (``cycle_had_successful_decrypt``), a sibling's
        ``OwnReportIdentityMismatchError`` -- its own server reports no longer
        decrypt; the cause is not measured, an unconfirmed example is a phone
        powered off for days -- is a per-device condition that must
        NOT advance the account-wide reauth budget and must NOT trigger reauth. This
        mirrors the per-tracker ``StaleOwnerKeyError`` (``stale=True``) treatment
        ("other devices are unaffected").

        Every OTHER ``DecryptionError`` is the exception (see
        ``_is_device_local_decrypt_failure``): the shared-key subclasses
        (``SharedKeyMissingError`` / ``SharedKeyMismatchError``) AND a plain
        identity-key derivation failure ("Identity key decryption failed.") all rest
        on the account-wide owner/shared key, so a sibling decrypting from cached
        owner/EIK material does NOT prove the key is healthy. Such failures stay on
        the account-wide reauth path even with sibling success -- otherwise a mixed
        cycle would strand the broken device without ever prompting for fresh
        secrets (the Codex finding class).

        Before the positive-proof gate the account-wide counter was advanced
        whenever a decrypt error was seen, regardless of sibling success, so a
        single offline device dragged a healthy multi-device account across
        ``_MAX_DECRYPT_FAILURES`` and tripped a spurious reauth (removing the
        offline device silenced it -- the observed bug).
        """
        # The explicit ``is not None`` narrows the type for the typed
        # note_decrypt_failure(error=...) call; it is logically redundant with the
        # predicate (which returns False for None) but keeps the predicate the
        # single source of truth for the account-wide DECISION.
        if cycle_decrypt_error is not None and self._decrypt_failure_is_account_wide(
            cycle_decrypt_error, cycle_had_successful_decrypt, sibling_decrypted
        ):
            # Account-wide failure: either NOT ONE device decrypted this cycle, OR
            # the failure is anything other than the device-local own-report class (a
            # shared-key subclass or a plain identity-key derivation failure) that a
            # sibling's cached-material success cannot refute. Advance the
            # consecutive-cycle counter exactly once; escalate (cooldown-gated) on
            # threshold.
            return self.note_decrypt_failure(
                stale=False, error=cycle_decrypt_error, device=None
            )

        # Either a clean cycle, or a per-device decrypt failure that a sibling
        # success refutes as account-wide. Never escalate to reauth from here.
        if cycle_decrypt_error is not None:
            # A sibling proved the shared key works (guard above), in this cycle
            # or at its latest request, so this failure is device-local. Log it
            # as a warning -- the account-wide escalation ERROR is reserved for the
            # genuinely account-wide path -- and leave the reauth budget untouched.
            _LOGGER.warning(
                "Location decryption failed for a device while another device "
                "decrypted successfully; the account shared key is "
                "healthy, so no re-authentication is required. Details: %s",
                cycle_decrypt_error,
            )
        # The status names an open gap that this cycle may not have asked about: a
        # poll often skips the tracker behind it. Any other status is refuted by
        # the success as before, even while a gap is open.
        open_gap_holds_status = (
            self._crypto_status_state is CryptoStatus.OWNER_KEY_VERSION_UNAVAILABLE
            and bool(open_owner_key_version_gaps(self._owner_key_version_scope() or ""))
        )
        if (
            cycle_had_successful_decrypt
            and not cycle_had_stale_key
            and not cycle_had_owner_key_version_gap
            and not open_gap_holds_status
        ):
            # Positive proof and no per-tracker stale key: heal the diagnostic
            # sensor (D6 OK source, single writer) and clear the error class with
            # it. Gating on ``not cycle_had_stale_key`` keeps a per-tracker
            # StaleOwnerKeyError's error class intact while its tracker_key_outdated
            # status persists. ``not cycle_had_owner_key_version_gap`` does the
            # same for owner_key_version_unavailable (issue #246): a sibling
            # decrypting says nothing about the missing owner-key version.
            self._set_crypto_status(CryptoStatus.OK)
            self._last_decrypt_error = None
        if cycle_had_successful_decrypt:
            # Clear the consecutive-decrypt counter only on POSITIVE proof the
            # account-wide shared key works, via the shared success entry point so
            # the poll path and the FCM background-push decode cannot drift apart.
            self.note_decrypt_success()
        return False

    def _finalize_cycle_decrypt_state(  # noqa: PLR0913 - keyword-only cycle flags
        self,
        *,
        cycle_decrypt_error: DecryptionError | None,
        cycle_had_successful_decrypt: bool,
        cycle_had_stale_key: bool,
        cycle_failed: bool,
        last_exception: Exception | None,
        cycle_had_owner_key_version_gap: bool = False,
        sibling_decrypted: bool = False,
    ) -> tuple[bool, Exception | None, ConfigEntryAuthFailed | None]:
        """Apply the cycle's decrypt verdict and reconcile the cycle-failure state.

        Runs :meth:`_resolve_cycle_decrypt_outcome` (the counter/sensor side
        effects) and then reconciles ``cycle_failed`` / ``last_exception`` with the
        verdict in ONE place, returning ``(cycle_failed, last_exception,
        reauth_exc)``. ``reauth_exc`` is non-``None`` iff the caller must escalate
        (request reauth and abort the cycle).

        The decrypt error must NOT contribute to the cycle-failure state at the
        point it is caught: whether it fails the whole coordinator update depends on
        the cross-device outcome resolved only after the loop. A per-device
        own-report failure that a sibling success refutes is benign and leaves
        ``cycle_failed`` / ``last_exception`` untouched, so a single offline/stale
        device no longer marks every poll failed (the Codex finding). Only a
        genuinely account-wide failure (see :meth:`_decrypt_failure_is_account_wide`)
        surfaces on the coordinator update; at the consecutive-cycle threshold it
        escalates to reauth. Failures from other device errors (timeouts, transient
        auth) set ``cycle_failed`` / ``last_exception`` independently and are
        preserved here untouched.
        """
        if self._resolve_cycle_decrypt_outcome(
            cycle_decrypt_error=cycle_decrypt_error,
            cycle_had_successful_decrypt=cycle_had_successful_decrypt,
            cycle_had_stale_key=cycle_had_stale_key,
            cycle_had_owner_key_version_gap=cycle_had_owner_key_version_gap,
            sibling_decrypted=sibling_decrypted,
        ):
            reauth_exc = ConfigEntryAuthFailed(
                "Location decryption keeps failing: the shared key "
                "is stale; a fresh secrets.json (re-authentication) "
                "is required"
            )
            reauth_exc.reauth_code = ReauthReasonCode.DECRYPT_STALE_KEY
            return True, reauth_exc, reauth_exc
        if self._decrypt_failure_is_account_wide(
            cycle_decrypt_error, cycle_had_successful_decrypt, sibling_decrypted
        ):
            # Genuine account-wide decrypt failure below the reauth threshold: the
            # cycle failed to decrypt account data, so surface it on the coordinator
            # update even though we do not yet force reauth.
            cycle_failed = True
            if last_exception is None:
                last_exception = cycle_decrypt_error
        # Otherwise: a clean cycle, or a per-device failure a sibling success
        # refuted. The decrypt error (if any) is benign and must NOT mark the
        # coordinator update failed.
        return cycle_failed, last_exception, None

    def note_decrypt_success(self) -> None:
        """Record a proven location decryption and clear the reauth budget.

        Shared success entry point that mirrors :meth:`note_decrypt_failure`. The
        account-wide ``_consecutive_decrypt_failures`` counter is *fed* from more
        than one source -- the poll cycle and the FCM background-push decode both
        increment it through ``note_decrypt_failure`` -- so the symmetric clear
        must be reachable from every automatic source that can observe positive
        proof the shared key still decrypts. A successful own/crowd location
        decrypt is exactly that proof, so it resets the counter that drives
        ``ConfigEntryAuthFailed`` escalation; otherwise non-consecutive failures
        from one source accumulate to the threshold and trip a spurious reauth.
        Idempotent and cheap when the counter is already zero.

        Intentionally touches ONLY the account-wide counter, not the diagnostic
        sensor surface (:class:`CryptoStatus` and ``_last_decrypt_error``): those
        are owned by the poll cycle, whose OK transition is additionally gated on
        the absence of a per-tracker stale key so it never flickers
        ``tracker_key_outdated`` -- nor the error class behind it -- away. A
        per-tracker ``StaleOwnerKeyError`` records ``_last_decrypt_error`` for the
        sensor while deliberately leaving this counter at zero, so clearing that
        field here would erase a still-relevant diagnostic on the very cycle a
        sibling tracker decrypts. A single background decode likewise has no
        cross-tracker cycle view, so this shared entry point only clears the
        account-wide reauth budget and leaves the per-tracker sensor surface to
        the poll loop. The push path heals the *account-wide* failure states via
        :meth:`note_background_decrypt_success`, which wraps this method.
        """
        if self._consecutive_decrypt_failures > 0:
            _LOGGER.info(
                "Location decryption succeeded; clearing %d decrypt failure(s).",
                self._consecutive_decrypt_failures,
            )
            self._consecutive_decrypt_failures = 0

    def note_background_decrypt_success(self) -> None:
        """Clear the reauth budget and heal the account-wide sensor from a push.

        Called only from the FCM background-push decode on positive proof of an
        authenticated coordinate (see ``_note_decrypt_success_for_entry``). It
        first clears the shared reauth budget via :meth:`note_decrypt_success`,
        then lifts the diagnostic encryption-key sensor out of the *account-wide*
        failure states (``SHARED_KEY_INVALID`` / ``SHARED_KEY_MISSING``) that the
        proof refutes: a successful decrypt with the account owner key proves the
        shared key works regardless of any single cycle's cross-tracker view, so
        push-only setups whose scheduled polls stay idle no longer leave the
        sensor stuck on a stale-key status the account has already recovered from.

        It deliberately does NOT touch ``TRACKER_KEY_OUTDATED``: a single
        background decode cannot prove a per-tracker outdated owner key has been
        re-paired (no cross-tracker view), so that per-tracker state -- and its
        error class -- stays owned by the poll cycle, which alone observes the
        absence of a stale key across all trackers. ``UNKNOWN`` is left untouched
        too: there is no failure to heal and the OK semantics stay anchored to
        observed account-wide proof, not fabricated before the first real signal.
        Routes through the single ``_set_crypto_status`` writer, so the sensor
        never diverges from the reauth escalation it visualizes.

        Owner-key version gaps (issue #246) heal here too, because a push-only
        setup may never run a poll cycle: the Repairs issue of every resolved
        version is deleted, and ``OWNER_KEY_VERSION_UNAVAILABLE`` returns to OK
        when no tracker of the account has an open gap. It does not matter who
        consumed the resolved versions: a poll cycle without a usable location
        may have done so before this push. The poll path keeps this status
        under the same condition (:meth:`_resolve_cycle_decrypt_outcome`).
        """
        self.note_decrypt_success()
        if self._crypto_status_state in (
            CryptoStatus.SHARED_KEY_INVALID,
            CryptoStatus.SHARED_KEY_MISSING,
        ):
            # Move status and error class together: they are one sensor surface.
            self._set_crypto_status(CryptoStatus.OK)
            self._last_decrypt_error = None
        self._delete_resolved_owner_key_version_issues()
        scope = self._owner_key_version_scope()
        if (
            scope is not None
            and not open_owner_key_version_gaps(scope)
            and self._crypto_status_state is CryptoStatus.OWNER_KEY_VERSION_UNAVAILABLE
        ):
            self._set_crypto_status(CryptoStatus.OK)
            self._last_decrypt_error = None

    def _owner_key_version_scope(self) -> str | None:
        """Return the entry id that scopes owner-key version gaps, if any.

        Matches the scope the decrypt path derives from the token cache
        (``TokenCache.entry_id``). Without a config entry there is no scope, so
        no Repairs issue is raised or deleted.
        """
        entry = getattr(self, "config_entry", None)
        entry_id = getattr(entry, "entry_id", None) if entry is not None else None
        return entry_id if isinstance(entry_id, str) and entry_id else None

    def _create_owner_key_version_issue(
        self, error: OwnerKeyVersionUnavailableError
    ) -> None:
        """Raise the Repairs issue of one owner-key version gap (issue #246).

        One issue per entry and required version, not fixable; the translation
        key names the remedy. Placeholders carry version numbers only.
        Best effort: a registry failure is logged by type and never breaks the
        decrypt-failure bookkeeping.
        """
        scope = self._owner_key_version_scope()
        if scope is None:
            return
        try:
            ir.async_create_issue(
                self.hass,
                DOMAIN,
                owner_key_version_issue_id(scope, error.required_version),
                is_fixable=False,
                is_persistent=False,
                severity=ir.IssueSeverity.ERROR,
                translation_key={
                    "login": ISSUE_OWNER_KEY_VERSION_LOGIN_KEY,
                    "vault": ISSUE_OWNER_KEY_VERSION_VAULT_KEY,
                    "report": ISSUE_OWNER_KEY_VERSION_REPORT_KEY,
                }[error.remedy],
                translation_placeholders={
                    "required_version": str(error.required_version),
                    "current_version": (
                        "-"
                        if error.current_version is None
                        else str(error.current_version)
                    ),
                    "bundle_versions": ", ".join(map(str, error.bundle_versions))
                    or "-",
                },
            )
        except Exception as err:  # noqa: BLE001 - Repairs is best effort
            _LOGGER.debug(
                "Failed to create owner-key version Repairs issue: %s",
                type(err).__name__,
            )

    def _delete_resolved_owner_key_version_issues(self) -> tuple[int, ...]:
        """Delete the Repairs issue of every resolved gap version; return them.

        Consumes the resolved versions of the entry's scope, so each version is
        deleted once, whether the success came from a poll cycle or a push.
        """
        scope = self._owner_key_version_scope()
        if scope is None:
            return ()
        resolved = consume_resolved_owner_key_versions(scope)
        for version in resolved:
            try:
                ir.async_delete_issue(
                    self.hass, DOMAIN, owner_key_version_issue_id(scope, version)
                )
            except Exception as err:  # noqa: BLE001 - Repairs is best effort
                _LOGGER.debug(
                    "Failed to delete owner-key version Repairs issue: %s",
                    type(err).__name__,
                )
        return resolved

    def _forget_owner_key_version_gaps(self, device_id: str) -> None:
        """Drop the version gaps of a removed tracker and their Repairs issues.

        The status stays: only a proven decryption sets it to OK.
        """
        scope = self._owner_key_version_scope()
        if scope is not None:
            forget_owner_key_version_gaps(scope, device_id)
            self._delete_resolved_owner_key_version_issues()

    def _retain_owner_key_version_gaps(self, fresh_list_ids: set[str]) -> None:
        """Drop the version gaps of trackers a complete, fresh list no longer has."""
        scope = self._owner_key_version_scope()
        if scope is not None:
            retain_owner_key_version_gaps(scope, fresh_list_ids)
            self._delete_resolved_owner_key_version_issues()

    def _is_on_hass_loop(self) -> bool:
        """Return True if currently executing on the HA event loop thread."""
        loop = self.hass.loop
        try:
            return asyncio.get_running_loop() is loop
        except RuntimeError:
            return False

    def _run_on_hass_loop(
        self,
        func: Callable[..., None],
        *args: Any,
        **kwargs: Any,
    ) -> None:
        """Schedule a plain callable to run on the HA loop thread ASAP.

        Note:
        - This is intentionally **fire-and-forget**; `call_soon_threadsafe` does not
          return the callable's result to the caller. Only use with functions that
          **return None** and are safe to run on the HA loop.
        """
        if kwargs:
            self.hass.loop.call_soon_threadsafe(
                functools.partial(func, *args, **kwargs)
            )
        else:
            self.hass.loop.call_soon_threadsafe(func, *args)

    def _dispatch_async_request_refresh(
        self, *, task_name: str, log_context: str
    ) -> None:
        """Invoke ``async_request_refresh`` safely regardless of its implementation."""
        fn = getattr(self, "async_request_refresh", None)
        if not callable(fn):
            return

        def _invoke() -> None:
            try:
                result = fn()
                if inspect.isawaitable(result):
                    self.hass.async_create_task(result, name=task_name)
            except Exception as err:
                _LOGGER.debug(
                    "async_request_refresh dispatch failed (%s): %s", log_context, err
                )

        if self._is_on_hass_loop():
            _invoke()
        else:
            self._run_on_hass_loop(_invoke)

    def _schedule_short_retry(self, delay_s: float = 5.0) -> None:
        """Schedule a short, coalesced refresh instead of shifting the poll baseline.

        Rationale:
        - When FCM/push is not ready, we *do not* advance `_last_poll_mono`.
          Advancing the baseline hides readiness transitions and can put the
          scheduler to "sleep". Instead, we request a short follow-up refresh.

        Behavior:
        - Coalesces multiple calls by cancelling a pending callback first.
        - Always runs on the HA event loop.

        Args:
            delay_s: Delay in seconds before requesting a coordinator refresh.
        """

        def _do_schedule() -> None:
            # Cancel a pending short retry (coalesce)
            if self._short_retry_cancel is not None:
                try:
                    self._short_retry_cancel()
                except Exception:  # defensive
                    pass
                finally:
                    self._short_retry_cancel = None

            # ``@callback``: Home Assistant runs a timer action without it in
            # its executor, off the event loop.
            @callback
            def _cb(_now: datetime) -> None:
                # Clear handle and request a refresh (non-blocking). A refresh
                # no longer starts a poll cycle, so the retry also arms the
                # wake-up time; a cycle held back only by push readiness
                # starts there.
                self._short_retry_cancel = None
                self._dispatch_async_request_refresh(
                    task_name=f"{DOMAIN}.short_retry_refresh",
                    log_context="short retry",
                )
                self._async_rearm_poll_wake()

            self._short_retry_cancel = async_call_later(
                self.hass, max(0.0, float(delay_s)), _cb
            )

        if self._is_on_hass_loop():
            _do_schedule()
        else:
            self._run_on_hass_loop(_do_schedule)

    async def _handle_dr_event(self, _event: Event) -> None:
        """Handle Device Registry changes by rebuilding poll targets (rare)."""
        self._reindex_poll_targets_from_device_registry()
        # After changes, request a refresh so the next tick uses the new target sets.
        self._dispatch_async_request_refresh(
            task_name=f"{DOMAIN}.dr_event_refresh",
            log_context="device registry event",
        )

    def _compute_type_cooldown_seconds(self, report_hint: str | None) -> int:
        """Return a server-aware cooldown duration in seconds for a crowdsourced report type.

        Derived from POPETS'25 observations:
        - "in_all_areas": ~10 min throttle window (minimum).
        - "high_traffic": ~5 min throttle window (minimum).

        IMPORTANT:
        - To guarantee effect, the applied cooldown is **never shorter than** the
          configured `location_poll_interval`. This ensures at least one scheduled
          poll cycle is skipped in practice.
        """
        if not report_hint:
            return 0

        # Guarantee the cooldown always spans at least one poll interval
        effective_poll = max(1, int(self.location_poll_interval))
        if report_hint == "in_all_areas":
            base_cooldown = _COOLDOWN_MIN_IN_ALL_AREAS_S
        elif report_hint == "high_traffic":
            base_cooldown = _COOLDOWN_MIN_HIGH_TRAFFIC_S
        else:
            return 0

        return max(base_cooldown, effective_poll)

    def _apply_report_type_cooldown(
        self, device_id: str, report_hint: str | None
    ) -> None:
        """Apply a per-device **poll** cooldown based on the crowdsourced report type.

        - Does nothing for None/unknown hints.
        - Uses monotonic time, and **extends** any existing cooldown (takes the max).
        - Internal only; does not touch public APIs or entity attributes.
        """
        try:
            seconds = int(self._compute_type_cooldown_seconds(report_hint))
        except Exception:  # defensive
            seconds = 0
        if seconds <= 0:
            return

        now_mono = time.monotonic()
        new_deadline = now_mono + float(seconds)
        prev_deadline = self._device_poll_cooldown_until.get(device_id, 0.0)
        if new_deadline > prev_deadline:
            self._device_poll_cooldown_until[device_id] = new_deadline
            _LOGGER.debug(
                "Applied %ss poll cooldown for %s (hint='%s', poll_interval=%ss)",
                seconds,
                device_id,
                report_hint,
                self.location_poll_interval,
            )

    # -------------------- Public read-only state for diagnostics/UI --------------------
    @property
    def is_polling(self) -> bool:
        """Expose current polling state (public read-only API).

        Returns:
            True if a polling cycle is currently in progress.
        """
        return self._is_polling

    def get_fcm_acquire_duration_seconds(
        self,
    ) -> float | None:
        """Duration between 'setup_start_monotonic' and 'fcm_acquired_monotonic'."""
        from .helpers.stats import get_duration as _get_duration_impl

        return _get_duration_impl(
            self.get_metric("setup_start_monotonic"),
            self.get_metric("fcm_acquired_monotonic"),
        )

    def get_last_poll_duration_seconds(
        self,
    ) -> float | None:
        """Duration of the most recent sequential polling cycle (if recorded)."""
        return self._get_duration("last_poll_start_mono", "last_poll_end_mono")

    # -------------------- FCM readiness checks --------------------
    def _is_fcm_ready_soft(self) -> bool:
        """Return True if push transport appears ready (no awaits, no I/O).

        Priority order:
          1) Ask API (single source of truth if available).
          2) Receiver-level booleans.
          3) Push-client heuristic (run_state + do_listen).
        """
        try:
            # 1) API knowledge (preferred)
            try:
                fn = getattr(self.api, "is_push_ready", None)
                if callable(fn):
                    return bool(fn())
            except Exception:
                pass

            # 2) Receiver-level flags
            fcm = self.hass.data.get(DOMAIN, {}).get("fcm_receiver")
            if not fcm:
                return False
            fatal_error: str | None = getattr(fcm, "_fatal_error", None)
            entry_id = self._entry_id()
            fatal_by_entry = getattr(fcm, "_fatal_errors", None)
            if isinstance(fatal_by_entry, Mapping) and entry_id:
                fatal_error = fatal_by_entry.get(entry_id) or fatal_error
            if isinstance(fatal_error, str) and fatal_error:
                return False
            for attr in ("is_ready", "ready"):
                val = getattr(fcm, attr, None)
                if isinstance(val, bool):
                    return val

            # 3) Heuristic: push client state (no enum import)
            pc = getattr(fcm, "pc", None)
            if pc is not None:
                state = getattr(pc, "run_state", None)
                state_name = getattr(state, "name", state)
                if state_name == "STARTED" and bool(getattr(pc, "do_listen", False)):
                    return True

            return False
        except Exception:
            return False

    def _note_fcm_deferral(self, now_mono: float) -> None:
        """Advance a quiet escalation timeline while FCM is not ready.

        FIX: Use less aggressive log levels to reduce log spam (#124).
        Emits at most:
            - one INFO after ~2 minutes (was WARNING after 60s)
            - one WARNING after ~5 minutes (was ERROR after 300s)
        Resets when readiness returns.
        """
        if self._fcm_defer_started_mono == 0.0:
            self._fcm_defer_started_mono = now_mono
            self._fcm_last_stage = 0
            self._set_fcm_status(
                FcmStatus.DEGRADED,
                reason="Push transport not ready; awaiting connection",
            )
            return
        elapsed = now_mono - self._fcm_defer_started_mono
        # Stage 1: After 2 minutes, log at INFO level (not WARNING)
        if elapsed >= 120 and self._fcm_last_stage < 1:
            self._fcm_last_stage = 1
            _LOGGER.info(
                "Push transport connection taking longer than expected (2 min). "
                "Push updates may be delayed, but polling continues."
            )
            self._set_fcm_status(
                FcmStatus.DEGRADED,
                reason="Push transport waiting for connection (2 min elapsed)",
            )
        # Stage 2: After 5 minutes, log at WARNING level (not ERROR)
        if elapsed >= 300 and self._fcm_last_stage < 2:
            self._fcm_last_stage = 2
            _LOGGER.warning(
                "Push transport not connected after 5 minutes. "
                "Check network connectivity and credentials if this persists."
            )
            self._set_fcm_status(
                FcmStatus.DISCONNECTED,
                reason="Push transport not connected after prolonged wait",
            )

    def _clear_fcm_deferral(self) -> None:
        """Clear the escalation timeline once FCM becomes ready (log once)."""
        if self._fcm_defer_started_mono:
            _LOGGER.info("FCM/push is ready; resuming scheduled polling.")
        self._fcm_defer_started_mono = 0.0
        self._fcm_last_stage = 0
        self._degraded_mode_warned = False
        self._set_fcm_status(FcmStatus.CONNECTED)

    def _nudge_fcm_supervisor(self) -> None:
        """Ask the FCM supervisor to wake up and retry connection immediately."""
        try:
            fcm = self.hass.data.get(DOMAIN, {}).get("fcm_receiver")
            if fcm is None:
                return
            nudge_fn = getattr(fcm, "nudge_retry", None)
            if callable(nudge_fn):
                entry_id = self._entry_id()
                nudge_fn(entry_id)
        except Exception:  # noqa: BLE001
            pass

    # -------------------- Poll timing prediction --------------------
    def _get_predicted_poll_times(self) -> dict[str, float]:
        """Predict the next update time of each tracker from its history.

        The history holds only reports that came without our own request;
        the answers of the poll cycle and the manual locate stay out of it.
        Returns a wall-clock time per tracker id. A tracker with fewer than
        two updates, or with intervals that scatter by more than 300 s, has
        no prediction.

        The histories of ignored trackers and of trackers whose automatic
        location requests are switched off (#242) are skipped. Both sets are read
        here because this runs before the refresh reads the ignore list. Other
        trackers the cycle does not poll, such as one disabled in Home
        Assistant's device registry, still count with their stored history.
        """

        history_store = getattr(self, "_device_update_history", None)
        if not history_store:
            return {}

        excluded = self._get_ignored_set()
        predictions: dict[str, float] = {}

        for dev_id, history in history_store.items():
            if dev_id in excluded or not self.is_automatic_polling_enabled(dev_id):
                continue
            if len(history) < 2:
                continue

            intervals = [
                history[idx + 1] - history[idx] for idx in range(len(history) - 1)
            ]
            avg_interval = mean(intervals)

            if len(intervals) >= 2 and stdev(intervals) > 300:
                continue

            predictions[dev_id] = history[-1] + avg_interval

        return predictions

    def _predicted_poll_blocks(self, now: float) -> dict[str, float]:
        """Return the end of the prediction block of each tracker.

        A tracker whose next report is predicted within its own interval
        is not asked before ``_PREDICTION_BUFFER_S`` after the prediction:
        the block waits for a report that comes by itself, which is likely
        to answer what the request would ask. The
        block holds back only that tracker. ``now`` is a reading of the
        monotonic clock; the wall-clock prediction is moved onto it by its
        distance from the present. A prediction in the past or beyond the
        tracker's interval blocks nothing.
        """
        predictions = self._get_predicted_poll_times()
        if not predictions:
            return {}
        wall_now = time.time()
        blocks: dict[str, float] = {}
        for dev_id, predicted in predictions.items():
            time_until = predicted - wall_now
            interval = float(self.effective_tracker_poll_interval(dev_id))
            if 0 < time_until <= interval:
                blocks[dev_id] = now + time_until + _PREDICTION_BUFFER_S
        return blocks

    # -------------------- Push transport error handling --------------------
    def _note_push_transport_problem(self, cooldown_s: int = 90) -> None:
        """Enter a temporary cooldown after a push transport failure to avoid spamming.

        Args:
            cooldown_s: The duration of the cooldown in seconds.
        """
        self._push_cooldown_until = time.monotonic() + cooldown_s
        self._push_ready_memo = False
        _LOGGER.debug(
            "Entering push cooldown for %ss after transport failure", cooldown_s
        )
        self._set_fcm_status(
            FcmStatus.DEGRADED,
            reason=f"Push transport recovering from error (cooldown {cooldown_s}s)",
        )

    def force_poll_due(self) -> None:
        """Make every tracker due at once (no private access required externally).

        Every tracker runs on its own schedule: without an anchor it is due at
        once and is anchored again at its next attempt. Three limits stay: the
        floor after the last attempt, ``device_poll_delay`` after the end of
        the last cycle (``_last_poll_mono`` is left as it is), and a phone row
        without a canonical ID keeps its anchor, so it is not asked before its
        class interval, as before the schedule per tracker.
        """
        anchors = self._poll_schedule_map("_poll_anchor_mono")
        for dev_id in [d for d in anchors if not is_phone_id(d)]:
            del anchors[dev_id]
        self._async_rearm_poll_wake()

    # ---------------------------- HA Coordinator ----------------------------
    async def _async_update_data(self) -> list[dict[str, Any]]:
        """Provide cached device data; trigger background poll if due.

        Discovery semantics:
        - Refresh the **full** lightweight device list (no executor) on a paced interval
          and reuse the cached list between refreshes.
        - Update presence and metadata caches for **all** devices.
        - The published snapshot (`self.data`) contains **all** devices (for dynamic entity creation).
        - The sequential **polling cycle** polls devices that are enabled in HA's Device Registry
          **for this config entry** and not explicitly ignored in integration options.

        Returns:
            A list of dictionaries, where each dictionary represents a device's state.

        Raises:
            ConfigEntryAuthFailed: If authentication fails during device list fetching.
            UpdateFailed: For other transient or unexpected errors.
        """
        try:
            # Outlier hold: the tick is the clock that ends a hold no
            # report resolved; first, so a failing device list cannot skip it.
            self._release_due_outlier_holds()
            # Check for fatal FCM errors (for example, 404/401 during registration) to trigger re-auth
            # FIX: Only trigger re-auth after multiple consecutive failures (#114)
            entry = self.config_entry
            runtime = getattr(entry, "runtime_data", None)
            fcm_receiver = getattr(runtime, "fcm_receiver", None)

            fatal_error: str | None = None
            if fcm_receiver is not None:
                fatal_by_entry = getattr(fcm_receiver, "_fatal_errors", None)
                entry_id = self._entry_id()

                if isinstance(fatal_by_entry, Mapping) and entry_id:
                    fatal_error = fatal_by_entry.get(entry_id)

            if isinstance(fatal_error, str) and fatal_error:
                # Iter-14 (Codex follow-up, channel-confusion): the FCM
                # receiver's supervisor-level "short-run crash loop" cap
                # publishes its terminal state into the SAME ``_fatal_errors``
                # map this re-auth escalation consumes. That defense is a
                # poison-message bulkhead (the user has to reload or
                # regenerate credentials per the repair issue, NOT
                # re-authenticate). Classify the fatal first so a cap-fired
                # listener-lifecycle fatal does not get reclassified as an
                # auth fatal after _FCM_ERROR_RETRY_THRESHOLD cycles and
                # push users into Home Assistant's re-auth flow.
                fatal_class = _classify_fcm_fatal(fatal_error)

                if fatal_class == _FCM_FATAL_CLASS_CRASH_LOOP_EXCLUDED:
                    # Reset any partial auth-error count so a later,
                    # unrelated auth fatal starts from zero rather than
                    # inheriting a stale count from the crash-loop window.
                    if self._fcm_error_count > 0:
                        _LOGGER.debug(
                            "FCM crash-loop fatal observed; resetting auth-"
                            "error counter (was %d). Repair issue surfaces "
                            "guidance, no re-auth.",
                            self._fcm_error_count,
                        )
                        self._fcm_error_count = 0
                        self._fcm_last_error = None
                else:
                    if fatal_class == _FCM_FATAL_CLASS_AUTH_IMMEDIATE:
                        # Fatal auth errors - fail immediately, no retry
                        _LOGGER.error(
                            "Fatal FCM authentication error: %s. Triggering re-authentication.",
                            fatal_error,
                        )
                        self._set_auth_state(failed=True, reason=fatal_error)
                        # F-4: this raise is caught by the ConfigEntryAuthFailed
                        # handler in _async_update_data (single recording choke
                        # point), so only tag the exception here; do NOT record
                        # directly to avoid a double record.
                        fcm_exc = ConfigEntryAuthFailed(fatal_error)
                        fcm_exc.reauth_code = ReauthReasonCode.FCM_AUTH_FATAL
                        raise fcm_exc

                    # Track consecutive FCM errors for transient issues
                    if fatal_error != self._fcm_last_error:
                        # New error type, reset counter
                        self._fcm_error_count = 1
                        self._fcm_last_error = fatal_error
                    else:
                        self._fcm_error_count += 1

                    # Only trigger re-auth after _FCM_ERROR_RETRY_THRESHOLD consecutive failures
                    if self._fcm_error_count >= _FCM_ERROR_RETRY_THRESHOLD:
                        _LOGGER.error(
                            "FCM error persisted after %d attempts: %s. Triggering re-authentication.",
                            self._fcm_error_count,
                            fatal_error,
                        )
                        self._set_auth_state(failed=True, reason=fatal_error)
                        # F-4: caught by the _async_update_data
                        # ConfigEntryAuthFailed handler (single recording choke
                        # point); tag only, do not record here.
                        fcm_exc = ConfigEntryAuthFailed(fatal_error)
                        fcm_exc.reauth_code = ReauthReasonCode.FCM_AUTH_FATAL
                        raise fcm_exc
                    else:
                        _LOGGER.warning(
                            "FCM error detected (%d/%d): %s. Will retry before triggering re-auth.",
                            self._fcm_error_count,
                            _FCM_ERROR_RETRY_THRESHOLD,
                            fatal_error,
                        )
            # No error - reset counter on successful check
            elif self._fcm_error_count > 0:
                _LOGGER.debug(
                    "FCM error cleared after %d attempts", self._fcm_error_count
                )
                self._fcm_error_count = 0
                self._fcm_last_error = None

            # One-time wait for FCM on first run.
            # FIX: Better user feedback during FCM initialization (#116)
            if not self._startup_complete:
                fcm_evt = getattr(self, "fcm_ready_event", None)
                if isinstance(fcm_evt, asyncio.Event) and not fcm_evt.is_set():
                    _LOGGER.info(
                        "Waiting for push notification service (FCM)... "
                        "This may take up to 15 seconds on first start."
                    )
                    try:
                        # Wait in 5-second increments with progress logging
                        for attempt in range(3):
                            try:
                                await asyncio.wait_for(fcm_evt.wait(), timeout=5.0)
                                _LOGGER.info("Push notification service is ready.")
                                break
                            except TimeoutError:
                                if attempt < 2:
                                    _LOGGER.debug(
                                        "FCM not ready yet, waiting... (%d/3)",
                                        attempt + 1,
                                    )
                        else:
                            # All 3 attempts exhausted
                            _LOGGER.warning(
                                "Push notification service not ready after 15s; "
                                "continuing in degraded mode. Push updates may be delayed."
                            )
                    except Exception as fcm_wait_err:
                        _LOGGER.debug("FCM wait error: %s", fcm_wait_err)
                self._startup_complete = True

            fcm_now_ready = self._is_fcm_ready_soft()
            if fcm_now_ready:
                self._set_fcm_status(FcmStatus.CONNECTED)
                # FIX: Clear deferral state as soon as FCM comes back, regardless
                # of whether a poll is due.  Without this, a forced poll during
                # an outage would update _last_poll_mono and the deferral would
                # linger until the next due window (up to effective_interval).
                if self._fcm_defer_started_mono:
                    self._clear_fcm_deferral()
                    # Trigger an immediate poll so we don't wait the full
                    # interval after a prolonged outage.
                    self.force_poll_due()
            elif self._fcm_last_stage < 2:
                self._set_fcm_status(
                    FcmStatus.DEGRADED,
                    reason="Push transport not ready; continuing with cached data",
                )

            list_check_mono = time.monotonic()
            list_due = (
                list_check_mono - self._last_list_poll_mono
            ) >= DEVICE_LIST_POLL_INTERVAL
            force_list_refresh = self._force_device_list_refresh
            if force_list_refresh:
                self._force_device_list_refresh = False
                force_reason = self._force_device_list_reason
                self._force_device_list_reason = None
                use_cached_list = False
                self._last_list_poll_mono = 0.0
                _LOGGER.debug(
                    "[%s] Device list refresh forced%s",
                    self._entry_id() or "unknown",
                    f" ({force_reason})" if force_reason else "",
                )
            else:
                use_cached_list = not list_due and bool(self._last_device_list)

            filtered_devices: list[dict[str, Any]]
            # Set only below, for a list fetched in this cycle that is not empty.
            # Cached, deferred and accepted-empty lists prove nothing about which
            # devices left the account (stale-device rules S-R1, S-R2).
            fresh_list_ids: set[str] | None = None
            dropped_candidates = 0
            # True only for a list fetched in this cycle without a skip reason:
            # the only kind that may count towards removing sound buttons.
            complete_list = False
            if use_cached_list:
                filtered_devices = list(self._last_device_list)
                self._set_api_status(ApiStatus.OK)
                _LOGGER.debug(
                    "Skipping device list refresh (next in %.0fs); using cached list (%d devices)",
                    max(
                        0.0,
                        DEVICE_LIST_POLL_INTERVAL
                        - (list_check_mono - self._last_list_poll_mono),
                    ),
                    len(filtered_devices),
                )
            else:
                # 1) Fetch the lightweight FULL device list using the native async API.
                # A fetch that raises makes the reported sound actions unknown
                # (sound pair rule). While it runs, the stored list stays the
                # answer: Play and Stop must not drop out on every fetch.
                try:
                    payload = await self.api.async_get_basic_device_list()
                except Exception:
                    self._sound_actions_valid = False
                    raise

                # Mirror the decoder's per-poll canonicless drop tally (written by
                # the main poll inside the fetch above) into the persisted stats.
                self._refresh_canonicless_drop_stats(self._entry_id())

                # Success path: if we were in an auth error state, clear it now.
                #
                # This is the strongest proof source in the integration FOR THE
                # ACCOUNT TOKEN, and that is all it is used for here. It was
                # briefly the transient counter's everyday reset source too; that
                # is history, and the paragraph below says why it had to stop.
                # `async_get_basic_device_list` has no non-throwing error exit.
                # Its OUTER `try` has nine except branches, all of which re-raise:
                # eight as `ConfigEntryAuthFailed` or `UpdateFailed`, the ninth a
                # bare `raise` that lets `asyncio.CancelledError` through. Four
                # further branches sit on inner `try`s and do swallow (a missing
                # username, two legacy-signature fallbacks, a missing email), but
                # none of them leaves the method. The method holds exactly one
                # `return`, and it is the success path. A return that got this far therefore
                # means Nova accepted the account token, which is exactly what
                # the AUTH STATE reports -- and an expired login raises before it
                # can reach this line, so it cannot mask itself here the way it
                # could through an empty location result. What the counter counts
                # is a different claim, and it is not settled here.
                #
                # Exactly ONE reset belongs in this branch, and it is the auth
                # state. Even that one belongs here and not above it: the cached
                # branch skips the call entirely and so proves nothing.
                #
                # The transient counter is deliberately NOT reset here, and that
                # is the correction of an earlier revision which did reset it.
                # This branch proves the ACCOUNT token; the counter counts the
                # action RPC accepting that same token, and the two are not the
                # same claim. Worse, they run on different clocks:
                # `DEVICE_LIST_POLL_INTERVAL` is a fixed 300 s while each
                # tracker's interval runs from 300 s to 86400 s. Zeroing a
                # per-cycle counter from this cadence produced one of two errors
                # at every ratio, both found in review and both pinned as tests
                # now: at a long poll interval the refresh cleared the count
                # before every single attempt and the escalation starved, at a
                # short one rejections that were never consecutive reached the
                # threshold. A streak is broken where it is counted -- by a poll
                # cycle that books no rejection (see the end of the device loop)
                # or by a pass that finds nothing to poll at all.
                self._set_auth_state(failed=False)
                self._set_api_status(ApiStatus.OK)

                # Normalize payloads and filter/dedupe devices using pure helpers
                device_candidates = _normalize_device_list_impl(payload)
                filtered_devices, seen_ids = _filter_and_dedupe_impl(device_candidates)

                # Log skipped devices for debugging (pure helper doesn't log)
                _logged_ids: set[str] = set()
                for candidate in device_candidates:
                    if not isinstance(candidate, Mapping):
                        continue
                    dev_id_raw = candidate.get("id")
                    if not isinstance(dev_id_raw, str) or not dev_id_raw.strip():
                        _LOGGER.debug("Skipping device without valid id: %r", candidate)
                        dropped_candidates += 1
                        continue
                    dev_id = dev_id_raw.strip()
                    if dev_id in _logged_ids:
                        _LOGGER.debug(
                            "Skipping duplicate device entry for id=%s", dev_id
                        )
                    _logged_ids.add(dev_id)

                # Minimal hardening against false empties (keep prior behaviour)
                if not filtered_devices:
                    self._empty_list_streak += 1
                    # Use helper to decide if we should defer the empty list
                    if _should_defer_empty_list_impl(
                        self._empty_list_streak,
                        _EMPTY_LIST_QUORUM,
                        bool(self._last_device_list),
                    ):
                        # Defer clearing once; keep previous view stable.
                        _LOGGER.debug(
                            "Successful empty device list received (%d/%d). Deferring clear until quorum is met.",
                            self._empty_list_streak,
                            _EMPTY_LIST_QUORUM,
                        )
                        filtered_devices = list(self._last_device_list)
                    else:
                        _LOGGER.debug(
                            "Accepting empty device list after %d consecutive empties.",
                            self._empty_list_streak,
                        )
                        # Once accepted, forget any prior list so snapshot becomes empty below.
                        self._last_device_list = []
                        self._last_list_poll_mono = list_check_mono
                else:
                    # Non-empty result: reset streak and remember latest good list.
                    self._empty_list_streak = 0
                    self._last_device_list = list(filtered_devices)
                    self._last_list_poll_mono = list_check_mono
                    fresh_list_ids = {dev["id"] for dev in filtered_devices}
                    # A listed id may be dropped and logged again later.
                    self._dropped_push_ids.difference_update(fresh_list_ids)

                # The reported actions drive the sound buttons as soon as the
                # list is fresh and not empty. An entry without a usable id says
                # nothing about the actions of the other devices, so it does not
                # make them unknown; it only keeps this list from counting
                # towards a removal, as in the stale-device rules.
                self._sound_actions_valid = bool(fresh_list_ids)
                complete_list = (
                    stale_list_skip_reason(
                        self._entry_id(),
                        fresh_list_ids,
                        dropped_candidates,
                        int(self.stats.get("canonicless_drop_warn", 0)),
                    )
                    is None
                )
                # Only a complete list shows that a tracker is gone.
                if fresh_list_ids and complete_list:
                    self._retain_owner_key_version_gaps(fresh_list_ids)

            # Presence is fed by the device list, pushes and manual locates,
            # not by the poll cadence, so its lifetime follows the device
            # list, which refreshes every DEVICE_LIST_POLL_INTERVAL seconds in
            # every account. A long tracker interval must not keep a tracker
            # that was removed at Google present for days.
            self._presence_ttl_s = _calculate_presence_ttl_impl(
                DEVICE_LIST_POLL_INTERVAL, 120
            )
            now_mono = time.monotonic()

            # Cold-start guard: if the very first seen list is empty, treat it as transient
            if not filtered_devices and self._last_nonempty_wall == 0.0:
                raise UpdateFailed(
                    "Cold start: empty device list; treating as transient.",
                    translation_domain=DOMAIN,
                    translation_key="cold_start_empty_device_list",
                )

            # Maintain owner index for FCM fallback routing (entry-scoped).
            self._sync_owner_index(filtered_devices)

            ignored = self._get_ignored_set()

            # Record presence timestamps from the full list (unfiltered by ignore)
            if filtered_devices:
                for dev in filtered_devices:
                    dev_id = dev["id"]
                    self._present_last_seen[dev_id] = now_mono
                # Keep a diagnostics-only set mirroring the latest non-empty list
                self._present_device_ids = {dev["id"] for dev in filtered_devices}
                self._last_nonempty_wall = now_mono
            # If the list is empty, leave _present_last_seen untouched; TTL will decide availability.

            # 2) Update internal name/capability caches for ALL devices
            name_cache = self._ensure_device_name_cache()
            for dev in filtered_devices:
                dev_id = dev["id"]
                raw_name = dev.get("name")
                # A device listed without a name keeps what the cache holds,
                # for example the name of a locate answer; its id never
                # becomes a name.
                if isinstance(raw_name, str) and raw_name.strip():
                    name_cache[dev_id] = raw_name

                # Normalize and cache the "can ring" capability
                if "can_ring" in dev:
                    can_ring = bool(dev.get("can_ring"))
                    slot = self._device_caps.setdefault(dev_id, {})
                    slot["can_ring"] = can_ring
                # Phones listed without a canonical ID also carry whether they
                # accept the stop-ring action 5 (decoder, from supportedActions).
                if "can_stop_ring" in dev:
                    self._device_caps.setdefault(dev_id, {})["can_stop_ring"] = bool(
                        dev.get("can_stop_ring")
                    )
                # The reported actions, the single source of the sound pair
                # rule (``sound_pair``); ``None`` when the row carries none.
                self._device_caps.setdefault(dev_id, {})["supported_actions"] = dev.get(
                    "supported_actions"
                )

                # Google's product image (``get_device_image_url``). Only an
                # allowed address is stored, and a list without one keeps the
                # stored address instead of erasing it.
                image_url = dev.get("image_url")
                if decoder.is_allowed_image_url(image_url):
                    self._device_caps.setdefault(dev_id, {})["image_url"] = image_url

            # 2.2) Seed the location cache with list-provided coordinates when available
            for dev in filtered_devices:
                dev_id = dev["id"]
                if dev_id in ignored:
                    continue

                lat = dev.get("latitude")
                lon = dev.get("longitude")
                if lat is None or lon is None:
                    continue

                if not self._normalize_coords(dev, device_label=dev_id):
                    continue

                # FIX #155: Skip seeding if cache already has fresher data
                # (e.g., from FCM push delivered between device list refreshes).
                # This prevents stale device-list coordinates from entering the
                # cache pipeline and causing unnecessary fusion/churn.
                incoming_ts = _normalize_epoch_seconds(dev.get("last_seen"))
                existing_cache = self._device_location_data.get(dev_id)
                if (
                    isinstance(existing_cache, Mapping)
                    and existing_cache.get("latitude") is not None
                ):
                    cached_ts = _normalize_epoch_seconds(
                        existing_cache.get("last_seen")
                    )
                    if cached_ts is not None and (
                        incoming_ts is None or incoming_ts <= cached_ts
                    ):
                        continue  # Cache has fresher or equal data, skip seed

                cache_seed = dict(dev)

                # Avoid poisoning the cache with explicit None accuracy values so
                # stationary clamps do not overwrite fresher accuracy readings.
                if cache_seed.get("accuracy") is None:
                    cache_seed.pop("accuracy", None)

                self.update_device_cache(dev_id, cache_seed, source="seed")

            # 2.5) Ensure Device Registry entries exist (service device + end-devices, namespaced)
            self._ensure_service_device_exists()
            created = self._ensure_registry_for_devices(filtered_devices, ignored)
            if created:
                _LOGGER.debug(
                    "Device Registry ensured/updated for %d device(s).", created
                )

            # 2.6) Remove tracker devices that left the Google account
            # (Integration Quality Scale rule ``stale-devices``). After the
            # ensure step, so creation and removal see the same registry. A
            # failure here must never fail the update cycle (S-R7).
            if fresh_list_ids is not None:
                try:
                    self._remove_stale_devices(
                        fresh_list_ids,
                        dropped_candidates=dropped_candidates,
                        canonicless_warn=int(
                            self.stats.get("canonicless_drop_warn", 0)
                        ),
                        canonicless_names=decoder.get_canonicless_name_counts(
                            self._entry_id() or ""
                        ),
                    )
                except Exception as err:  # noqa: BLE001 - S-R7, logged once
                    # Polling record (AGENTS.md section 5): the exception text
                    # can carry account data, which no level may log, so INFO
                    # and above name its class and DEBUG the log-safe summary.
                    _LOGGER.warning(
                        "[%s] Removing devices that left the Google account failed (%s)",
                        self._entry_id() or "unknown",
                        type(err).__name__,
                    )
                    _LOGGER.debug(
                        "[%s] Stale-device removal error detail: %s",
                        self._entry_id() or "unknown",
                        describe_exception(err),
                    )

            # 2.7) Sound buttons of devices that report no sound action go
            # after STALE_REMOVAL_REQUIRED_MISSES counting lists in a row
            # (sound pair rule). Only a complete list fetched in this cycle counts.
            sound_misses = plan_sound_button_misses(
                self._sound_button_misses,
                {
                    dev["id"]: dev.get("supported_actions")
                    for dev in filtered_devices
                    if dev["id"] not in ignored
                },
                list_counts=complete_list,
                required=STALE_REMOVAL_REQUIRED_MISSES,
            )
            self._sound_button_misses = sound_misses.misses
            sound_entry_id = self._entry_id()
            if sound_misses.remove and sound_entry_id:
                async_dispatcher_send(
                    self.hass,
                    sound_buttons_removed_signal(sound_entry_id),
                    sound_misses.remove,
                )

            # 3) Decide whether to trigger a poll cycle (monotonic clock)
            # Build list of devices to POLL:
            # Poll devices that have at least one enabled DR entry for this config entry;
            # if a device has no DR entry yet, include it to allow initial discovery.
            # Only trackers whose automatic location requests were turned on
            # (#242) enter an automatic path; a tracker without a choice is off.
            devices_to_poll: list[dict[str, Any]] = []
            for dev in filtered_devices:
                dev_id = dev["id"]
                if dev_id in ignored or not self.is_automatic_polling_enabled(dev_id):
                    continue
                if (
                    dev_id in self._enabled_poll_device_ids
                    or dev_id not in self._devices_with_entry
                ):
                    devices_to_poll.append(dev)

            # A tracker that is no longer pollable (switched off, ignored, gone)
            # leaves the open auth round: it will not be asked, so it cannot end
            # the round, and the empty answers of its siblings break the streak
            # again, as they did when one cycle asked every tracker.
            round_ids = getattr(self, "_transient_auth_round", None)
            if isinstance(round_ids, set) and round_ids:
                round_ids &= {dev["id"] for dev in devices_to_poll}
            if (
                filtered_devices
                and not devices_to_poll
                and not self._is_polling
                and self._consecutive_transient_auth_failures > 0
            ):
                # The account HAS devices and not one of them is pollable: every
                # tracker is disabled or ignored. No cycle will run, so the
                # release path the cycle owns is unreachable and a booked streak
                # would stand for as long as that lasts -- until a tracker is
                # re-enabled weeks later and its first rejection inherits the old
                # count into a premature reauth.
                #
                # `filtered_devices` is part of the condition and not decoration.
                # Without it this also fires when the LIST came back empty, which
                # happens on a backend hiccup once the two-pass empty-list quorum
                # accepts it -- and clearing a rejection budget on the strength of
                # an outage is precisely what the second half of the end-of-cycle
                # condition below refuses to do.
                #
                # Measured on the PRE-cooldown list on purpose: a device held
                # back only by its poll cooldown has proved nothing, and clearing
                # on that would be a starvation path of its own.
                #
                # `not self._is_polling` for a related reason. The poll cycle is a
                # fire-and-forget task, so a refresh can arrive while an earlier
                # cycle is still asking its devices. A cycle in flight owns the
                # streak it is spending; clearing it here would turn a standing 2
                # into a 1 the moment that cycle books, and with no further cycle
                # able to run the escalation would be lost for good.
                _LOGGER.info(
                    "No pollable device remains; clearing %d transient auth failure(s).",
                    self._consecutive_transient_auth_failures,
                )
                self._consecutive_transient_auth_failures = 0
                self._last_transient_auth_error = None

            # Automatic requests start only at the wake-up time of this
            # account (``_async_on_poll_wake``), never in this tick: the tick
            # keeps the device list, the presence and the snapshot. The
            # candidates are kept here; the wake-up filters them again by the
            # switch and the ignore list and picks the trackers due by their
            # own schedule.
            self._poll_candidates = self._with_cached_names(devices_to_poll)
            self._async_rearm_poll_wake()

            # 4) Build data snapshot for devices visible to the user (ignore-filter applied)
            visible_devices = self._with_cached_names(
                [dev for dev in filtered_devices if dev["id"] not in ignored]
            )
            self._refresh_subentry_index(visible_devices)
            snapshot = await self._async_build_device_snapshot_with_fallbacks(
                visible_devices
            )
            self._store_subentry_snapshots(snapshot)

            _LOGGER.debug(
                "Returning %d device entries; wake-up armed=%s",
                len(snapshot),
                getattr(self, "_poll_wake_cancel", None) is not None,
            )
            return snapshot

        except asyncio.CancelledError:
            raise
        except ConfigEntryAuthFailed as auth_exc:
            # Surface up to HA to trigger re-auth flow; create Repairs issue & flag before bubbling up.
            reason = self._short_error_message(auth_exc)
            self._set_api_status(ApiStatus.REAUTH, reason=reason)
            self._set_auth_state(
                failed=True,
                reason=f"Auth failed while fetching device list: {reason}",
            )
            # FIX 3: single recording choke point for the awaited-refresh path.
            # The reason code rides on the exception attribute (set at the raise
            # site, e.g. api.py / polling FCM-fatal); default to UNKNOWN when the
            # exception carries none.
            self.record_reauth_reason(
                getattr(auth_exc, "reauth_code", ReauthReasonCode.UNKNOWN),
                origin="polling.py:_async_update_data",
            )
            raise auth_exc
        except UpdateFailed as update_err:
            # Let pre-wrapped UpdateFailed bubble as-is after updating status
            self._set_api_status(
                ApiStatus.ERROR,
                reason=self._short_error_message(update_err),
            )
            raise
        except Exception as err:
            # Record and raise as UpdateFailed per coordinator contract
            self.note_error(err, where="_async_update_data")
            message = self._short_error_message(err)
            self._set_api_status(ApiStatus.ERROR, reason=message)
            _LOGGER.exception("Unexpected error during coordinator update")
            raise UpdateFailed(
                f"{type(err).__name__}: {err}",
                translation_domain=DOMAIN,
                translation_key="update_unexpected_error",
                translation_placeholders={"error_type": type(err).__name__},
            ) from err

    def _request_poll_reauth(self, reauth_exc: ConfigEntryAuthFailed) -> None:
        """Start the config-entry reauth flow from the background poll cycle.

        ``_async_start_poll_cycle`` runs as a background task (not
        awaited by the refresh; the task is held in ``_poll_cycle_task`` only so
        it can be cancelled on unload and on Home Assistant stop), so a raised
        ``ConfigEntryAuthFailed`` never reaches the awaited
        coordinator refresh and Home Assistant's automatic reauth
        (``_async_refresh`` -> ``ConfigEntry.async_start_reauth``) is never
        triggered. Start the entry-scoped reauth flow directly instead, mirroring
        the manual-locate (``locate.py``) and FCM-receiver paths. The caller still
        records ``reauth_exc`` as ``last_exception`` so the ``finally`` block marks
        the update failed via ``async_set_update_error``.
        """
        # FIX 3: single recording choke point for the fire-and-forget poll path.
        # All six poll-cycle reauth sites (including the 2074 pre-converted
        # ConfigEntryAuthFailed catch) funnel through here, so record exactly
        # once. The reason code rides on the exception attribute when present.
        self.record_reauth_reason(
            getattr(reauth_exc, "reauth_code", ReauthReasonCode.UNKNOWN),
            origin="polling.py:_request_poll_reauth",
        )
        entry = getattr(self, "config_entry", None)
        if entry is None:
            _LOGGER.debug("Cannot start reauth from poll cycle: no config entry bound.")
            return
        try:
            # ``ConfigEntry.async_start_reauth`` is a synchronous @callback that
            # returns None and schedules the flow itself; awaiting it would raise
            # TypeError. Call it without await (mirrors locate.py and
            # fcm_receiver_ha.py).
            entry.async_start_reauth(self.hass)
            _LOGGER.warning("Poll cycle triggered re-authentication: %s", reauth_exc)
        except Exception as reauth_err:  # pragma: no cover - defensive
            _LOGGER.debug("Failed to start reauth flow from poll cycle: %s", reauth_err)

    # ---------------------------- Polling Cycle -----------------------------
    def _poll_schedule_map(self, name: str) -> dict[str, float]:
        """Return the schedule mapping ``name``, created if missing.

        Created lazily for coordinators built via ``__new__`` in tests.
        """
        mapping = getattr(self, name, None)
        if not isinstance(mapping, dict):
            mapping = {}
            setattr(self, name, mapping)
        return mapping

    def _poll_candidate_schedules(
        self, devices: list[dict[str, Any]], now: float, *, with_floor: bool = True
    ) -> tuple[dict[str, dict[str, Any]], list[PollCandidate]]:
        """Return the rows by id and the schedule of each device, in order.

        A device listed twice is kept once, at its first position. With
        ``with_floor=False`` the floor after the last attempt is left out.
        """
        anchors = self._poll_schedule_map("_poll_anchor_mono")
        last_sent = self._poll_schedule_map("_poll_last_sent_mono")
        # The floor runs from every POST stamp, a manual one included, as in
        # ``_floor_blocks``; else a manual locate that brought no fix left its
        # tracker due and the wake-up started empty cycles until the floor
        # ended.
        post_stamps = getattr(self, "_locate_requested_mono", None) or {}
        blocks = self._predicted_poll_blocks(now)
        by_id: dict[str, dict[str, Any]] = {}
        candidates: list[PollCandidate] = []
        for dev in devices:
            dev_id = dev["id"]
            if dev_id in by_id:
                continue
            by_id[dev_id] = dev
            candidates.append(
                PollCandidate(
                    device_id=dev_id,
                    anchor=anchors.get(dev_id),
                    interval=float(self.effective_tracker_poll_interval(dev_id)),
                    last_sent=(
                        _latest(last_sent.get(dev_id), post_stamps.get(dev_id))
                        if with_floor
                        else None
                    ),
                    # The same floor the guarded request checks, so a tracker
                    # within it is never due and no empty cycle is woken.
                    floor=float(self.tracker_request_floor_s()) if with_floor else 0.0,
                    blocked_until=blocks.get(dev_id),
                    offset=self._poll_start_offset(),
                    started=finite_or_none(
                        getattr(self, "_poll_schedule_started_mono", None)
                    ),
                )
            )
        return by_id, candidates

    def _poll_schedule_holds(
        self, devices: list[dict[str, Any]], now: float
    ) -> dict[str, float]:
        """Return when each device's schedule lets it be asked, floor left out.

        The same terms as ``_poll_candidate_schedules`` (due time, start term,
        predicted block) without the floor after the last attempt: the poll
        cycle compares this value at a tracker's turn with its value at the
        start of the cycle, and the floor has its own check in the guarded
        request.
        """
        _by_id, candidates = self._poll_candidate_schedules(
            devices, now, with_floor=False
        )
        return {
            candidate.device_id: candidate.eligible_at() for candidate in candidates
        }

    def _poll_start_offset(self) -> float:
        """Return the start offset of this account in seconds, 0.0 without one."""
        return finite_or_none(getattr(self, "_poll_start_offset_s", 0.0)) or 0.0

    def _with_cached_names(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Return the list rows, each nameless one as a copy with its cached name.

        A copy, because the stored list must keep showing which devices it left
        without a name. Whoever shows a list row or names it in a request or a
        log line takes it from here.
        """
        name_cache = self._ensure_device_name_cache()
        named: list[dict[str, Any]] = []
        for row in rows:
            name = row.get("name")
            cached_name = name_cache.get(row.get("id", ""))
            if cached_name and (not isinstance(name, str) or not name.strip()):
                named.append({**row, "name": cached_name})
            else:
                named.append(row)
        return named

    def _live_poll_candidates(self) -> list[dict[str, Any]]:
        """Return the stored candidates still enabled and not ignored now.

        The tick stores the candidates; a switch turned off or a device added
        to the ignore list since then takes effect at once, not at the next
        tick.
        """
        stored = getattr(self, "_poll_candidates", None) or []
        if not stored:
            return []
        ignored = self._get_ignored_set()
        return [
            dev
            for dev in stored
            if dev.get("id") not in ignored
            and self.is_automatic_polling_enabled(dev["id"])
        ]

    def _poll_wake_target(self, now: float) -> float | None:
        """Return the next wake-up time on the monotonic clock, or ``None``.

        The earliest moment any candidate may be asked, never before ``now``
        and never sooner than ``device_poll_delay`` after the end of the last
        cycle.
        """
        _by_id, candidates = self._poll_candidate_schedules(
            self._live_poll_candidates(), now
        )
        # ``None`` without any candidate; the schedules skip only duplicates.
        # A tracker whose device lock is held (a manual locate runs) is not
        # due: the locate arms the wake-up again when it ends.
        candidates = [
            cand
            for cand in candidates
            if not self._get_device_lock(cand.device_id).locked()
        ]
        earliest = next_wake_at(candidates)
        if earliest is None:
            return None
        wake_at = max(now, earliest)
        last_end = finite_or_none(getattr(self, "_last_poll_mono", None))
        if last_end:
            wake_at = max(wake_at, last_end + float(self.device_poll_delay))
        return wake_at

    def _cancel_poll_wake(self) -> None:
        """Remove a pending wake-up timer, if any."""
        cancel = getattr(self, "_poll_wake_cancel", None)
        self._poll_wake_cancel = None
        if cancel is not None:
            try:
                cancel()
            except Exception as err:  # noqa: BLE001 - a stale remover must not raise here
                _LOGGER.debug(
                    "Ignoring a failed poll wake-up remover: %s",
                    describe_exception(err),
                )

    def _arm_poll_wake(self, delay: float) -> None:
        """Arm the wake-up ``delay`` seconds from now, replacing a pending one.

        The schedule runs on ``time.monotonic``; the timer takes the distance,
        not a time of the event loop. ``_poll_call_later`` replaces
        ``async_call_later`` in tests.
        """
        self._cancel_poll_wake()
        call_later = getattr(self, "_poll_call_later", None) or async_call_later
        self._poll_wake_cancel = call_later(
            self.hass, max(0.0, float(delay)), self._async_on_poll_wake
        )

    def _async_rearm_poll_wake(self) -> None:
        """Arm the wake-up time of this account after any change of state.

        Runs on the event loop, like every caller.

        Called after the tick, at the end of a cycle, after a push or manual
        locate moved an anchor, after a change of a tracker's interval or
        switch, after ``purge_device`` and ``force_poll_due``. Arms nothing
        while the entry is torn down, while polling is disabled in the entry's
        system options, or when no candidate is left.
        """
        self._cancel_poll_wake()
        if getattr(self, "_poll_cycle_teardown", False):
            return
        entry = getattr(self, "config_entry", None)
        if entry is not None and getattr(entry, "pref_disable_polling", False) is True:
            return
        now_mono = time.monotonic()
        # The schedule starts with the first wake-up that has a candidate, not
        # in the constructor: the setup may take longer than the start offset,
        # and a start already past would leave the offset without effect.
        stamp_start = getattr(self, "_poll_schedule_started_mono", None) is None
        if stamp_start:
            self._poll_schedule_started_mono = now_mono
        wake_at = self._poll_wake_target(now_mono)
        if wake_at is None:
            if stamp_start:
                self._poll_schedule_started_mono = None
            return
        self._arm_poll_wake(wake_at - now_mono)

    # ``@callback``: Home Assistant runs a timer action without it in its
    # executor, off the event loop (``get_hassjob_callable_job_type``).
    @callback
    def _async_on_poll_wake(self, _now: Any = None) -> None:
        """Start the poll cycle for the trackers due now; the only start.

        A wake-up during a cycle does nothing: the end of the cycle arms the
        next one. While push transport is not ready the wake-up comes back
        after ``min(5, interval / 2)`` seconds and forces the cycle after
        ``_PUSH_NOT_READY_TIMEOUT_S``.
        """
        self._poll_wake_cancel = None
        if getattr(self, "_poll_cycle_teardown", False) or self._is_polling:
            return
        running = getattr(self, "_poll_cycle_task", None)
        if running is not None and not running.done():
            return
        now_mono = time.monotonic()
        live = self._live_poll_candidates()
        due = self._order_due_poll_devices(live, now_mono) if live else []
        if not due:
            self._async_rearm_poll_wake()
            return
        effective_interval = max(self.location_poll_interval, self.min_poll_interval)
        force_poll = False
        if not self._is_fcm_ready_soft():
            # No anchor moves; come back shortly and escalate politely.
            self._note_fcm_deferral(now_mono)
            defer_started = self._fcm_defer_started_mono or 0.0
            if defer_started and now_mono - defer_started >= _PUSH_NOT_READY_TIMEOUT_S:
                force_poll = True
            else:
                self._arm_poll_wake(min(5.0, effective_interval / 2.0))
                return
        elif self._fcm_defer_started_mono:
            self._clear_fcm_deferral()

        if force_poll:
            if not self._degraded_mode_warned:
                _LOGGER.warning(
                    "Push transport unavailable for %ds; forcing poll cycle.",
                    _PUSH_NOT_READY_TIMEOUT_S,
                )
            else:
                _LOGGER.debug(
                    "Push transport still unavailable; forcing poll cycle.",
                )
            # Nudge FCM supervisor to retry connection sooner
            self._nudge_fcm_supervisor()
        _LOGGER.debug("Scheduling background polling cycle (devices=%d)", len(due))
        # Sequential requests and inter-device delays must not hold up HA
        # startup. Keep the handle for our teardown cleanup; entry-managed
        # background tasks also cancel on unload.
        poll_cycle = self._async_start_poll_cycle(due, force=force_poll)
        if self.config_entry is not None:
            self._poll_cycle_task = self.config_entry.async_create_background_task(
                self.hass, poll_cycle, name=f"{DOMAIN}.poll_cycle"
            )
        else:
            self._poll_cycle_task = self.hass.async_create_background_task(
                poll_cycle, name=f"{DOMAIN}.poll_cycle"
            )

    def poll_schedule_diagnostics(self) -> dict[str, Any]:
        """Return the wake-up and the schedule of each candidate, without ids.

        ``trackers`` follows the order of the candidates: seconds until each
        may be asked and the last measured distance between two attempts.
        """
        now_mono = time.monotonic()
        wake_at = self._poll_wake_target(now_mono)
        _by_id, candidates = self._poll_candidate_schedules(
            self._live_poll_candidates(), now_mono
        )
        gaps = self._poll_schedule_map("_poll_last_gap_s")

        def _seconds(value: float | None) -> float | None:
            if value is None or not math.isfinite(value):
                return 0.0 if value is not None and value < 0 else None
            return round(max(0.0, value), 1)

        last_cycle = finite_or_none(self.get_last_poll_duration_seconds())
        return {
            "next_wake_in_s": None if wake_at is None else _seconds(wake_at - now_mono),
            "wake_armed": getattr(self, "_poll_wake_cancel", None) is not None,
            "start_offset_s": round(self._poll_start_offset(), 1),
            "last_cycle_s": None if last_cycle is None else round(last_cycle, 1),
            "trackers": [
                {
                    "due_in_s": _seconds(candidate.eligible_at() - now_mono),
                    "last_gap_s": _seconds(gaps.get(candidate.device_id)),
                }
                for candidate in candidates
            ],
        }

    def _extend_transient_auth_round(self, rejecting_ids: set[str]) -> bool:
        """Add ``rejecting_ids`` to the open round; False if a new round starts.

        A cycle asks only the trackers due at its wake-up, often one. Raising
        the streak per cycle would make three trackers rejected one after the
        other worth three cycles, and an expired login would escalate within
        minutes instead of after three requests of the same tracker. A round
        therefore ends when a tracker that was already rejected in it is
        rejected again; a cycle whose trackers are all new to the round only
        joins it. With no streak (it was cleared) or no open round, every
        rejection starts one. For one tracker, or for trackers asked in the
        same cycle, a round is a cycle as before.
        """
        current = getattr(self, "_transient_auth_round", None)
        if (
            not isinstance(current, set)
            or not current
            or self._consecutive_transient_auth_failures <= 0
            or current & rejecting_ids
        ):
            return False
        current |= rejecting_ids
        _LOGGER.debug(
            "Poll cycle booked a credential rejection into the open round "
            "(%d tracker(s) so far).",
            len(current),
        )
        return True

    def _weak_accept_breaks_round(self, weak_accept_ids: set[str]) -> bool:
        """Return True if empty answers of ``weak_accept_ids`` break the streak.

        With no open round every accepted request breaks it, as before the
        rounds; with an open round only an answer of a tracker in it does
        (``_extend_transient_auth_round``). Read through ``getattr`` like the
        other round sites, so a coordinator without the field counts as one
        without an open round.
        """
        current = getattr(self, "_transient_auth_round", None)
        if not isinstance(current, set) or not current:
            return True
        return bool(current & weak_accept_ids)

    def _book_latest_poll_verdicts(
        self,
        *,
        asked_ids: set[str],
        rejected_ids: set[str],
        not_accepted_ids: set[str],
        decrypted_ids: set[str],
    ) -> _LatestPollVerdicts:
        """Book each asked tracker's answer; judge the account on the latest ones.

        A wake-up asks only the trackers due then, often one, so a cycle is no
        longer the account. The account-wide verdicts after the loop (every
        request refused, none accepted, no location decrypted) therefore read
        the latest answer of every tracker that may be asked automatically:
        the stored candidates still switched on and not ignored, plus the ones
        this cycle asked (they were due). An asked tracker books
        ``rejected``, ``not_accepted`` or ``decrypted``; any other outcome (an
        empty answer, a timeout, a failed decryption) removes its entry. A
        tracker not asked keeps its entry, one that may no longer be asked
        loses it, and one never asked has none, so the refusal verdict waits
        until each tracker has answered. When every tracker is asked in one
        cycle, this is the cycle's own verdict, as before. Read through
        ``getattr`` like the auth round, for coordinators built without
        ``__init__``.
        """
        latest = getattr(self, "_poll_latest_verdicts", None)
        if not isinstance(latest, dict):
            latest = {}
            self._poll_latest_verdicts = latest
        for dev_id in asked_ids:
            if dev_id in rejected_ids:
                latest[dev_id] = "rejected"
            elif dev_id in not_accepted_ids:
                latest[dev_id] = "not_accepted"
            elif dev_id in decrypted_ids:
                latest[dev_id] = "decrypted"
            else:
                latest.pop(dev_id, None)
        ignored = self._get_ignored_set()
        eligible = {dev["id"] for dev in self._live_poll_candidates()}
        eligible |= {
            dev_id
            for dev_id in asked_ids
            if dev_id not in ignored and self.is_automatic_polling_enabled(dev_id)
        }
        for gone in set(latest) - eligible:
            del latest[gone]
        answers = [latest.get(dev_id) for dev_id in eligible]
        rejected = answers.count("rejected")
        not_accepted = answers.count("not_accepted")
        return _LatestPollVerdicts(
            every_refused=bool(eligible) and rejected + not_accepted == len(eligible),
            rejected=rejected,
            not_accepted=not_accepted,
            decrypted="decrypted" in answers,
        )

    def next_automatic_poll_utc(self, device_id: str) -> datetime | None:
        """Return when ``device_id`` may next be asked automatically, in UTC.

        The time comes from the schedule the wake-up uses
        (``_poll_candidate_schedules``), moved from the monotonic clock onto
        the wall clock; a tracker without a schedule is due now. ``None`` while
        automatic polling is off for the tracker or it is ignored.
        """
        if device_id in self._get_ignored_set():
            return None
        if not self.is_automatic_polling_enabled(device_id):
            return None
        now_mono = time.monotonic()
        _by_id, candidates = self._poll_candidate_schedules(
            [{"id": device_id}], now_mono
        )
        wait_s = max(0.0, candidates[0].eligible_at() - now_mono)
        return datetime.fromtimestamp(time.time() + wait_s, tz=UTC)

    def last_automatic_poll_gap_s(self, device_id: str) -> float | None:
        """Return the last measured distance between two attempts of ``device_id``."""
        return finite_or_none(
            self._poll_schedule_map("_poll_last_gap_s").get(device_id)
        )

    def _order_due_poll_devices(
        self, devices: list[dict[str, Any]], now: float
    ) -> list[dict[str, Any]]:
        """Return the devices that are due at ``now``, in due order.

        Each device runs on its own schedule
        (``coordinator/helpers/poll_schedule.py``): due one interval
        (``effective_tracker_poll_interval``) after its anchor, never sooner
        than ``tracker_request_floor_s()`` after its last attempt, and not before the
        block from its predicted report ends (``_predicted_poll_blocks``). A
        device without an anchor is due at once. Equal due times keep the
        order of ``devices``.

        A manual locate writes no cooldown: after it the new anchor and the
        floor keep the distance.
        """
        by_id, candidates = self._poll_candidate_schedules(devices, now)
        return [by_id[dev_id] for dev_id in order_due_devices(candidates, now)]

    async def _async_guarded_request(
        self,
        device_id: str,
        call: Callable[[], Awaitable[_T]],
        *,
        outer_timeout: float | None,
        press: bool = False,
    ) -> _T | RequestSkipped:
        """Send one location request for ``device_id`` unless the floor forbids it.

        The caller holds the device lock and wraps this call in
        ``stamp_on_dispatch``. Under the lock and right before the request the
        floor is checked once more (for a button press: the release time), so
        a manual locate that ended in the pause before this tracker is not
        followed by a second request. The ``finally`` only plans the release
        of the locate button; notifying listeners and arming the wake-up
        belong to the caller, after the lock is released.
        """
        assert self._get_device_lock(device_id).locked()
        before = finite_or_none(
            (getattr(self, "_locate_requested_mono", None) or {}).get(device_id)
        )
        try:
            if not press:
                if self._floor_blocks(device_id):
                    return REQUEST_SKIPPED_FLOOR
            elif self._press_blocks(device_id):
                return REQUEST_SKIPPED_FLOOR
            if outer_timeout is None:
                return await call()
            return await asyncio.wait_for(call(), timeout=outer_timeout)
        finally:
            self._schedule_button_release(device_id, before)

    def _schedule_button_release(self, device_id: str, before: float | None) -> None:
        """Plan the release of the locate button after a request with a POST stamp."""
        if getattr(self, "_poll_cycle_teardown", False):
            return
        after = finite_or_none(
            (getattr(self, "_locate_requested_mono", None) or {}).get(device_id)
        )
        if after is None or after == before:
            return
        self._arm_button_release(device_id)

    def _arm_button_release(self, device_id: str) -> None:
        """Arm one release timer for ``device_id``, replacing an older one."""
        release_at = self._locate_release_at(device_id)
        if release_at is None:
            return
        handles = getattr(self, "_button_release_cancel", None)
        if handles is None:
            handles = {}
            self._button_release_cancel = handles
        old = handles.pop(device_id, None)
        if old is not None:
            try:
                old()
            except Exception as err:  # noqa: BLE001 - a stale remover must not raise here
                _LOGGER.debug(
                    "Ignoring a failed button release remover: %s",
                    describe_exception(err),
                )
        # Own seam, apart from ``_poll_call_later``: a test that records the
        # wake-up keeps one timer and must not see the release timers.
        call_later = getattr(self, "_release_call_later", None) or async_call_later
        handle = call_later(
            self.hass,
            max(0.0, release_at - time.monotonic()),
            functools.partial(self._async_on_button_release, device_id),
        )
        # The test stub of ``async_call_later`` returns ``None``.
        if handle is not None:
            handles[device_id] = handle

    # ``@callback``: Home Assistant runs a timer action without it in its
    # executor, off the event loop.
    @callback
    def _async_on_button_release(self, device_id: str, _now: Any = None) -> None:
        """Notify listeners when the locate button of ``device_id`` is free again.

        A report that arrived after the request can move the release time
        later; then the timer is armed once more.
        """
        handles = getattr(self, "_button_release_cancel", None) or {}
        handles.pop(device_id, None)
        self.async_update_listeners()
        if getattr(self, "_poll_cycle_teardown", False):
            return
        release_at = self._locate_release_at(device_id)
        if release_at is not None and release_at > time.monotonic():
            self._arm_button_release(device_id)

    def _advance_poll_schedule(self, dev_id: str, prev: float | None) -> None:
        """Move the schedule of ``dev_id`` to the attempt that just ended.

        ``prev`` is the POST stamp read before the attempt. A new stamp means
        the request left the host, and its moment is the attempt time; without
        one (the attempt stopped before its POST, or was refused before it) the
        attempt time is now. Either way the schedule moves: a tracker that
        keeps failing is retried once per interval, not at every cycle.
        ``_poll_last_sent_mono`` holds the attempt time, not a POST stamp.
        """
        stamps = getattr(self, "_locate_requested_mono", None) or {}
        sent = finite_or_none(stamps.get(dev_id))
        sent_at = sent if sent is not None and sent != prev else time.monotonic()
        interval = float(self.effective_tracker_poll_interval(dev_id))
        anchors = self._poll_schedule_map("_poll_anchor_mono")
        last_sent = self._poll_schedule_map("_poll_last_sent_mono")
        anchors[dev_id] = advance_anchor(
            anchors.get(dev_id), sent_at, interval, self._poll_start_offset()
        )
        previous = finite_or_none(last_sent.get(dev_id))
        if previous is not None:
            self._poll_schedule_map("_poll_last_gap_s")[dev_id] = sent_at - previous
        last_sent[dev_id] = sent_at

    def _reanchor_poll_schedule(self, dev_id: str, at: float) -> None:
        """Anchor the schedule of ``dev_id`` on a location report at ``at``.

        A report (a push that carries a location, a successful manual
        locate) answers what the next automatic request would ask, so the
        next one is due one interval after the report. Only the anchor
        moves: the time of the last attempt, from which the floor counts,
        stays, because a report is not an attempt of the cycle. ``at`` is a
        reading of the monotonic clock. The caller stores the anchors
        (``_persist_poll_anchors``) once it has anchored every tracker of
        the report.
        """
        interval = float(self.effective_tracker_poll_interval(dev_id))
        anchors = self._poll_schedule_map("_poll_anchor_mono")
        anchors[dev_id] = advance_anchor(
            anchors.get(dev_id), at, interval, self._poll_start_offset()
        )

    def _persist_poll_anchors(self) -> None:
        """Store the anchor of each tracker for the next start.

        The monotonic clock starts again at boot, so each anchor is stored as a
        wall-clock epoch: ``now_wall - (now_mono - anchor)``. The write runs as
        a task of its own; this method never waits for the cache and never
        raises, because it is called from the ``finally`` of the poll cycle.
        """
        try:
            now_mono = time.monotonic()
            now_wall = time.time()
            record = {
                dev_id: now_wall - (now_mono - anchor)
                for dev_id, anchor in self._poll_schedule_map(
                    "_poll_anchor_mono"
                ).items()
                if finite_or_none(anchor) is not None
            }
            create_task = getattr(
                self.hass, "async_create_background_task", self.hass.async_create_task
            )
            save = self._async_save_poll_anchors(record)
            try:
                try:
                    create_task(save, name=f"{DOMAIN}.save_poll_anchors")
                except TypeError:
                    # A scheduler may take only the coroutine (test doubles of
                    # ``async_create_task``); hand it over without the name.
                    create_task(save)
            except BaseException:
                # Nothing took the coroutine: close it, so it is not left
                # behind un-awaited.
                save.close()
                raise
        except Exception as err:  # noqa: BLE001 - must not break the cycle end
            _LOGGER.debug(
                "Failed to schedule saving poll anchors: %s", describe_exception(err)
            )

    async def _async_save_poll_anchors(self, record: dict[str, float]) -> None:
        """Write the anchors built by ``_persist_poll_anchors`` to the cache."""
        cache = getattr(self, "_cache", None)
        if cache is None:
            return
        try:
            await cache.async_set_cached_value("poll_anchor_at", record)
        except Exception as err:  # noqa: BLE001 - a failed write keeps the old record
            _LOGGER.debug(
                "Failed to save poll anchors to cache: %s", describe_exception(err)
            )

    async def _async_start_poll_cycle(
        self,
        devices: list[dict[str, Any]],
        *,
        force: bool = False,
    ) -> None:
        """Run a full sequential polling cycle in a background task.

        This runs with a lock to avoid overlapping cycles, updates the
        internal cache, and pushes snapshots at start and end.

        Throttling awareness:
        - If a device returns a crowdsourced location with `_report_hint` equal to
          "in_all_areas" (~10 min throttle) or "high_traffic" (~5 min throttle),
          we apply a per-device cooldown so subsequent polls avoid the throttled window.
          (See POPETS'25 for measured behaviour.)
        - The cooldown is at least the server minimum and at least one user poll interval.

        Args:
            devices: A list of device dictionaries to poll.
        """
        if not devices:
            return

        async with self._poll_lock:
            if self._is_polling:
                return

            # Double-check FCM readiness inside the lock to avoid a narrow race:
            # if readiness regressed between scheduling and execution, skip cleanly
            # unless we are explicitly forcing the cycle after a prolonged outage.
            if not self._is_fcm_ready_soft():
                if not force:
                    # No baseline jump; schedule a short retry and keep escalation ticking.
                    self._note_fcm_deferral(time.monotonic())
                    self._schedule_short_retry(5.0)
                    return
                if not self._degraded_mode_warned:
                    _LOGGER.warning(
                        "Starting poll cycle without push transport; continuing in degraded mode."
                    )
                    self._degraded_mode_warned = True
                else:
                    _LOGGER.debug(
                        "Poll cycle still without push transport (degraded mode)."
                    )
            elif self._fcm_defer_started_mono:
                # If we were deferring previously, clear the escalation timeline.
                self._clear_fcm_deferral()

            self._is_polling = True
            self.safe_update_metric("last_poll_start_mono", time.monotonic())
            _LOGGER.debug("Starting sequential poll of %d devices", len(devices))

            google_home_filter = self._get_google_home_filter()

            last_exception: Exception | None = None
            _any_device_got_data = False
            try:
                cycle_failed = False
                # First account-wide decryption error seen this cycle (None == the
                # cycle was decrypt-clean). The account-wide failure counter is a
                # per-cycle quantity: it is advanced exactly once after the device
                # loop, never per device. In a multi-device account a single healthy
                # tracker must not mask a persistently un-decryptable shared key on
                # the others, so both the escalation and the reset gate are
                # cycle-scoped. Consequence (deliberate): in the escalation cycle the
                # whole device loop runs to completion before the single escalation
                # fires, so the remaining trackers still get one (failing) Nova call.
                # That is the rare end-state cost of per-cycle counting.
                # A new poll cycle grants one owner-key refresh claim per account
                # (version gap, issue #246).
                _cycle_entry = getattr(self, "config_entry", None)
                if _cycle_entry is not None:
                    begin_owner_key_poll_cycle(_cycle_entry.entry_id)
                cycle_decrypt_error: DecryptionError | None = None
                # True if any device hit a per-tracker StaleOwnerKeyError this
                # cycle. Such cycles must NOT be reported as crypto OK even when
                # the account-wide key is healthy, so the diagnostic sensor does
                # not flicker away the tracker_key_outdated state.
                cycle_had_stale_key = False
                # True if any device hit an OwnerKeyVersionUnavailableError this
                # cycle (owner-key version gap, issue #246). Like
                # cycle_had_stale_key it keeps a sibling's success from flickering
                # owner_key_version_unavailable to OK.
                cycle_had_owner_key_version_gap = False
                # True once a device returns usable location data without a
                # DecryptionError: positive proof the shared key works. Crypto OK
                # requires this proof, not merely the absence of a decrypt error
                # (a cycle of pure timeouts must not flicker a stale key to OK).
                cycle_had_successful_decrypt = False
                # Devices this cycle whose location request the server refused
                # with a non-credential 4xx. A single rejection stays a
                # per-device skip; only a cycle in which EVERY device was
                # refused is account-wide on the rejections' own terms.
                # Deliberately NOT the same shape as the decrypt verdict above:
                # that one gates on `cycle_had_successful_decrypt`, a positive
                # proof. The request path has no such proof to gate on. It used
                # to have none at all, because `api.async_get_device_location`
                # returned the same empty dict for a healthy idle BLE tag as for
                # a 5xx, a 429, a protobuf decode failure or a Nova logic error.
                # PLAN_GFMY_EMPTY_RESULT_DISTINGUISHABLE narrowed that, and
                # measured, it narrowed LESS than the old list suggests: what now
                # arrives as `LocationRequestNotAcceptedError` on the branch below
                # is what `async_nova_request` raises -- the 5xx and the 429 on
                # their own rungs, anything else through the generic guard. The
                # protobuf decode failure does NOT: on this path it is raised
                # inside the FCM callback, i.e. AFTER the accept line, and the
                # callback catches it itself and hands back an empty result. The
                # Nova logic error is not raised anywhere in the tree at all,
                # so it never told us anything either way. Measured with a
                # pattern this comment does not itself match, because the naive
                # grep for the raise statement now finds this very line:
                # `grep -rn 'raise NovaLogic''Error' custom_components/`.
                # So an empty result is narrower evidence than it was, and still
                # not proof that anything worked. It remains the outcome of the
                # idle tag, of every failure the FCM callback absorbs, and of the
                # post-accept branches of the locate flow -- not a closed list,
                # which is the point: this counter must not be read as evidence.
                cycle_rejected_devices = 0
                # Counted separately from `cycle_rejected_devices` rather than
                # folded into it, because the two say different things and only
                # their SUM answers the cycle-level question.
                #
                # The difference is NOT flow position, and saying so would be
                # measurably wrong: `location_request.py` re-raises the
                # non-credential 4xx from the same `try` that produces the 5xx
                # and the 429, all of them BEFORE the `Location request accepted`
                # line. Neither kind reached the accept point.
                #
                # The difference is what the outcome says. A REJECTION is the
                # server's answer ABOUT THIS DEVICE -- "not this one", typically
                # a tracker deleted from the account. A NON-ACCEPTED request is
                # the absence of such an answer: the request did not leave this
                # integration as accepted, usually for a reason on the way to the
                # server (a 5xx, a 429, a network error, a failed FCM
                # registration).
                #
                # Resist sharpening that into "permanent versus transient". It
                # holds for the common cases and breaks on `no_fcm_token`, whose
                # source returns None for a canonic id that is not present in the
                # receiver's device set -- device-specific and not transient at
                # all. Both counts mean only "this device contributed no
                # evidence", which is what the post-loop guard needs; they are
                # kept apart so whoever reads the log can tell a configuration
                # change from an outage.
                cycle_unaccepted_devices = 0
                # Trackers skipped at their turn because their automatic
                # switch went off after the cycle was planned (#242). They were
                # never asked, so the post-loop guards judge the cycle on the
                # trackers that were: ``len(devices)`` minus these.
                cycle_skipped_devices = 0
                # The same trackers by id, so the asked ones can be told apart
                # from them after the loop (``_book_latest_poll_verdicts``).
                cycle_skipped_ids: set[str] = set()
                # The trackers refused, not accepted or decrypted this cycle,
                # booked per tracker after the loop.
                cycle_rejected_ids: set[str] = set()
                cycle_unaccepted_ids: set[str] = set()
                cycle_decrypted_ids: set[str] = set()
                # Monotonic time of the last POST of this cycle; the pause
                # between two trackers is measured from it.
                cycle_last_post_mono: float | None = None
                # True once ANY device in this cycle booked a transient auth
                # failure. A cycle that books none zeroes
                # `_consecutive_transient_auth_failures` after the loop: that is
                # the counter's everyday reset source, and it runs on the same
                # clock that increments it.
                cycle_booked_transient_auth = False
                # How many devices got a request this cycle that was not
                # refused: a location with content, or an empty result, which is
                # the FCM wait returning without raising.
                #
                # The second case is WEAK and knowingly so. Four pre-accept
                # failures still arrive as an empty dict (an unregistered FCM
                # provider, a provider returning None, a missing token cache, a
                # late ImportError), so an empty result does not prove Nova took
                # the request -- it proves only that nothing raised. That is
                # enough to break a streak of rejections and deliberately not
                # enough to clear the auth state, which is why the two verdicts
                # sit at different sites.
                #
                # What is NOT counted here: a timeout, a 5xx, a non-credential
                # rejection, a stale owner key, a decryption failure and a
                # LocationRequestNotAcceptedError. Each of those says nothing in
                # either direction, and a cycle made of nothing but those must
                # not clear a rejection budget on the strength of an outage.
                # The price of that choice is stated at the end of the loop.
                cycle_accepted_requests = 0
                # How many devices returned a location WITH content: the one
                # strong proof on this path. Kept as a cycle-wide tally because
                # the reauth verdict is a cycle-wide verdict, and a proof held by
                # any device outranks a non-permanent rejection by another.
                cycle_content_proofs = 0
                # First device that booked a rejection this cycle, with its
                # error. The end-of-cycle verdict names them, so the message a
                # user sees still points at a concrete tracker.
                first_rejecting_device: str | None = None
                first_rejection_error: Exception | None = None
                # Second slot, for a failure that had to queue behind a rejection.
                # See the timeout branch below for why a rejection cannot simply
                # be overwritten.
                independent_error: Exception | None = None
                # Trackers that booked a rejection in this cycle; the verdict
                # after the loop compares them with the current round.
                cycle_rejecting_ids: set[str] = set()
                # Trackers whose request was accepted without content. Such an
                # answer breaks the streak only for a tracker of the open round.
                cycle_weak_accept_ids: set[str] = set()
                # Each tracker's schedule hold when the cycle starts; at its
                # turn a hold that moved later is a reason to skip it.
                planned_holds = self._poll_schedule_holds(devices, time.monotonic())
                for idx, dev in enumerate(devices):
                    dev_id = dev["id"]
                    dev_name = dev.get("name", dev_id)
                    # The switch is read live: a tracker switched off after
                    # the cycle was planned is skipped at its turn (#242).
                    if not self.is_automatic_polling_enabled(dev_id):
                        _LOGGER.debug(
                            "Sequential poll: skipping %s (%d/%d), automatic "
                            "location requests are switched off",
                            dev_name,
                            idx + 1,
                            len(devices),
                        )
                        cycle_skipped_devices += 1
                        cycle_skipped_ids.add(dev_id)
                        continue
                    # The pause between two trackers comes at the turn of the
                    # next one and follows the last POST of this cycle: a
                    # tracker that sent nothing adds none, an empty answer
                    # after a POST still gets one.
                    if cycle_last_post_mono is not None:
                        pause_s = (
                            cycle_last_post_mono
                            + self.device_poll_delay
                            - time.monotonic()
                        )
                        if pause_s > 0:
                            await asyncio.sleep(pause_s)
                    # The list was chosen at the wake-up; every await since
                    # (the pause, earlier trackers' requests) may have changed
                    # this tracker's switch or schedule: a longer interval, a
                    # push that moved its anchor, a predicted report. Read
                    # both live at its turn and skip it without touching its
                    # anchor when it may no longer be asked. The floor is not
                    # part of this check: the guarded request below checks it.
                    # No await between this check and taking the lock below.
                    if not self.is_automatic_polling_enabled(dev_id):
                        _LOGGER.debug(
                            "Sequential poll: skipping %s (%d/%d), automatic "
                            "location requests were switched off during the cycle",
                            dev_name,
                            idx + 1,
                            len(devices),
                        )
                        cycle_skipped_devices += 1
                        cycle_skipped_ids.add(dev_id)
                        continue
                    turn_mono = time.monotonic()
                    hold_now = self._poll_schedule_holds([dev], turn_mono).get(
                        dev_id, -math.inf
                    )
                    if (
                        hold_now > turn_mono
                        and hold_now
                        > planned_holds.get(dev_id, -math.inf) + _HOLD_MOVE_TOLERANCE_S
                    ):
                        _LOGGER.debug(
                            "Sequential poll: skipping %s (%d/%d), no longer "
                            "due under its current schedule",
                            dev_name,
                            idx + 1,
                            len(devices),
                        )
                        cycle_skipped_devices += 1
                        cycle_skipped_ids.add(dev_id)
                        continue
                    # A manual locate of this tracker holds its device lock:
                    # skip the tracker instead of waiting behind it.
                    lock = self._get_device_lock(dev_id)
                    if lock.locked():
                        _LOGGER.debug(
                            "Sequential poll: skipping %s (%d/%d), a manual "
                            "locate of it is running",
                            dev_name,
                            idx + 1,
                            len(devices),
                        )
                        cycle_skipped_devices += 1
                        cycle_skipped_ids.add(dev_id)
                        continue
                    _LOGGER.debug(
                        "Sequential poll: requesting location for %s (%d/%d)",
                        dev_name,
                        idx + 1,
                        len(devices),
                    )

                    # POST stamp before the attempt; the ``finally`` below moves
                    # the schedule from it, whatever the outcome.
                    prev_post_stamp = finite_or_none(
                        (getattr(self, "_locate_requested_mono", None) or {}).get(
                            dev_id
                        )
                    )
                    floor_skipped = False
                    try:
                        async with lock:
                            self.async_update_listeners()
                            try:
                                # Protect API awaitable with an outer guard that is
                                # strictly larger than the inner FCM wait
                                # (LOCATION_REQUEST_TIMEOUT_S, see
                                # NovaApi/.../location_request.py). Equal nested budgets
                                # make this outer guard win the race and raise a spurious
                                # TimeoutError before the inner request can return its
                                # clean empty result (Nygard: stagger nested timeouts).
                                # The transport stamps the device immediately before it
                                # POSTs the request (helpers/locate_clock.py): an attempt
                                # cut off or failing in its push or token phase leaves
                                # no stamp. The observer is a context variable, and
                                # ``wait_for`` awaits the call in this task (Python 3.12
                                # and later), so it reaches the request. Created lazily
                                # for coordinators built without __init__.
                                self._locate_requested_mono = ensure_locate_stamps(
                                    getattr(self, "_locate_requested_mono", None)
                                )
                                # The same POST counts the request as automatic (#242).
                                self._locate_request_counts = ensure_locate_counts(
                                    getattr(self, "_locate_request_counts", None)
                                )
                                with stamp_on_dispatch(
                                    self._locate_requested_mono,
                                    dev_id,
                                    counts=self._locate_request_counts,
                                    kind="auto",
                                ):
                                    location = await self._async_guarded_request(
                                        dev_id,
                                        lambda: self.api.async_get_device_location(
                                            dev_id, dev_name
                                        ),
                                        outer_timeout=POLL_DEVICE_OUTER_TIMEOUT_S,
                                    )

                                if location is REQUEST_SKIPPED_FLOOR:
                                    # Requested within the floor since the cycle was
                                    # planned (a manual locate ended in the pause): no
                                    # request, no count, and the anchor stays where
                                    # that locate put it.
                                    _LOGGER.debug(
                                        "Sequential poll: skipping %s (%d/%d), "
                                        "requested within the floor",
                                        dev_name,
                                        idx + 1,
                                        len(devices),
                                    )
                                    floor_skipped = True
                                    cycle_skipped_devices += 1
                                    cycle_skipped_ids.add(dev_id)
                                    continue

                                if not location:
                                    # Expected for BLE tags with no reporter nearby: the
                                    # inner FCM wait returns an empty result rather than
                                    # raising. This is a healthy idle outcome, not a fault:
                                    # DEBUG per poll, INFO once for a device that stays
                                    # silent (see _note_empty_location_result).
                                    self._note_empty_location_result(dev_id, dev_name)
                                    self._log_idle_poll_diagnostics(
                                        dev_id, dev_name, source="empty-result"
                                    )
                                    # Weak evidence, and deliberately only counted as
                                    # such: the request was accepted, which is not the
                                    # same as the credentials being proven. It breaks a
                                    # streak of rejections; it does not clear the auth
                                    # state, and it does not zero the counter here.
                                    cycle_accepted_requests += 1
                                    cycle_weak_accept_ids.add(dev_id)
                                    continue

                                self._note_location_content(dev_id, dev_name)

                                # A location WITH content, and only that, proves on this
                                # path that the credentials worked -- the same rule the
                                # sound handlers state at their own sites ("only an
                                # ACCEPTED submission proves the credentials worked").
                                # An empty return proves only that nothing raised.
                                #
                                # The guard above therefore runs FIRST. It used not to,
                                # and that was the defect: an empty dict is WEAK evidence
                                # that the request was accepted, not proof of it. The 5xx,
                                # the 429, the network error and the failed FCM
                                # registration raise LocationRequestNotAcceptedError today
                                # instead of flattening into {}, but four pre-accept
                                # failures still arrive here as an empty dict (an
                                # unregistered FCM receiver provider, a provider returning
                                # None, a missing token cache, and a failure binding the
                                # lazily imported decrypt / eid-info modules), because they
                                # are raised before the handler that would convert them.
                                #
                                # The cost of getting this wrong is not cosmetic. The
                                # counter exists to escalate a genuinely expired login
                                # after _MAX_TRANSIENT_AUTH_FAILURES cycles; a fleet with
                                # one idle BLE tag cleared it on every single pass, so the
                                # threshold was never reached and the re-auth prompt this
                                # mechanism was built for never appeared.
                                self._set_auth_state(failed=False)
                                cycle_content_proofs += 1
                                # Behaviour-neutral today and kept as an invariant, not
                                # as a live effect: a mutation that drops this line kills
                                # no test, because the reset two lines down already zeroes
                                # the counter at this very site. It is here so the tally
                                # means what its name says -- every accepted request of
                                # this cycle -- for the day that site-local reset moves or
                                # goes away.
                                cycle_accepted_requests += 1
                                if self._consecutive_transient_auth_failures > 0:
                                    _LOGGER.info(
                                        "Location request succeeded; clearing %d transient auth failure(s).",
                                        self._consecutive_transient_auth_failures,
                                    )
                                    self._consecutive_transient_auth_failures = 0
                                    self._last_transient_auth_error = None

                                # A device returned an authenticated coordinate report
                                # without raising a DecryptionError: positive proof the
                                # account-wide shared key still decrypts. Gate the crypto OK
                                # state on this. Truthy-but-unauthenticated rows -- a
                                # metadata_only sentinel (secrets-bundle key material) or a
                                # SEMANTIC row (no decrypted coordinates) -- prove nothing, so
                                # one report-less device must not mask another device's stale
                                # key for the whole cycle.
                                #
                                # The proof is a property of the WHOLE response, but
                                # api.async_get_device_location collapses it to a single
                                # display record (newest last_seen) that can be a report-less
                                # SEMANTIC row even when a sibling coordinate report decrypted.
                                # It therefore carries the full-list verdict in the internal
                                # _decrypt_proven hint; pop it here (leak-safe, like
                                # _report_hint) and prefer it. Fall back to the collapsed
                                # record only when the hint is absent (legacy/mocked stubs).
                                decrypt_proven = location.pop("_decrypt_proven", None)
                                if decrypt_proven is None:
                                    decrypt_proven = is_real_location_record(location)
                                if decrypt_proven:
                                    cycle_had_successful_decrypt = True
                                    cycle_decrypted_ids.add(dev_id)

                                self._record_semantic_label(location, device_id=dev_id)
                                raw_semantic_name = (
                                    location.get("semantic_name")
                                    if isinstance(location.get("semantic_name"), str)
                                    else None
                                )
                                semantic_replaced = False

                                cached_loc = self._device_location_data.get(dev_id)
                                is_replay = False
                                if isinstance(cached_loc, Mapping):
                                    new_ts = _normalize_epoch_seconds(
                                        location.get("last_seen")
                                    )
                                    old_ts = _normalize_epoch_seconds(
                                        cached_loc.get("last_seen")
                                    )
                                    if (
                                        new_ts is not None
                                        and old_ts is not None
                                        and new_ts == old_ts
                                    ):
                                        is_replay = True

                                location["is_replayed"] = is_replay

                                # Tally the REPORTED accuracy class here (#216), which is
                                # before the fusion AND before anything can substitute the
                                # value. Before the fusion because the gate may reject and
                                # this loop then skips to the next device, so a counter
                                # after it would miss exactly the coarse fixes the
                                # distribution is for. Before the substitutions because
                                # ``_apply_semantic_mapping`` writes an anchor radius and
                                # the two preserve-sites below reuse the CACHED accuracy
                                # via ``carry_reused_accuracy``: counted after either, a
                                # semantic-only response would enter the distribution as a
                                # freshly reported measurement and pull it towards whatever
                                # happened to be cached. This distribution answers "what do
                                # incoming fixes report", so a response that reports no
                                # accuracy of its own must not appear in it at all.
                                #
                                # A REPLAY is not an incoming fix. The poll returned a
                                # report timestamp we already hold, so counting it would
                                # let the distribution follow the poll interval instead
                                # of the reports - a device that reports once an hour and
                                # is polled every five minutes would enter its class
                                # twelve times. The marker is set either way, so
                                # ``update_device_cache`` does not tally it later: the
                                # decision "not counted" belongs here.
                                #
                                # ``is_replayed_report`` rather than the ``is_replay``
                                # flag above: that flag compares against the PUBLISHED
                                # row only, and a fix the accuracy gate rejected leaves
                                # that row untouched by design. Its report is stored
                                # aside, so every later poll of it would look new - for
                                # exactly the coarse fixes this distribution is for.
                                if self.claim_report_for_tally(dev_id, location):
                                    self.count_accuracy_class(location)
                                location["_accuracy_counted"] = True

                                mapping_applied = self._apply_semantic_mapping(location)

                                # --- Apply Google Home filter (keep parity with FCM push path) ---
                                # Consume coordinate substitution from the filter when needed.
                                semantic_name = location.get("semantic_name")
                                if (
                                    not mapping_applied
                                    and not is_replay
                                    and semantic_name
                                    and google_home_filter is not None
                                ):
                                    try:
                                        (
                                            should_filter,
                                            replacement_attrs,
                                        ) = google_home_filter.should_filter_detection(
                                            dev_id, semantic_name
                                        )
                                    except Exception as gf_err:
                                        _LOGGER.debug(
                                            "Google Home filter error for %s: %s",
                                            dev_name,
                                            gf_err,
                                        )
                                    else:
                                        if should_filter:
                                            _LOGGER.warning(
                                                "Filtering out Google Home spam detection for %s",
                                                dev_id,
                                            )
                                            _LOGGER.debug(
                                                "Device %s is named %s",
                                                dev_id,
                                                dev_name,
                                            )
                                            continue
                                        if replacement_attrs:
                                            prev_location = (
                                                self._device_location_data.get(dev_id)
                                            )
                                            keep_previous_precise = self._should_preserve_precise_home_coordinates(
                                                prev_location, replacement_attrs
                                            )

                                            location = dict(location)
                                            if (
                                                keep_previous_precise
                                                and prev_location is not None
                                            ):
                                                _LOGGER.debug(
                                                    "Google Home filter: %s detected at '%s', preserving previous precise coordinates",
                                                    dev_name,
                                                    semantic_name,
                                                )
                                                location["latitude"] = prev_location[
                                                    "latitude"
                                                ]
                                                location["longitude"] = prev_location[
                                                    "longitude"
                                                ]
                                                # Carry the producer flag with the reused
                                                # accuracy so a preserved estimated fallback
                                                # is not reclassified as a real measurement.
                                                carry_reused_accuracy(
                                                    location, prev_location
                                                )
                                            else:
                                                # Unattended poll path: this record names
                                                # the device by its id; the display name
                                                # and the Google Home label go to the DEBUG
                                                # record below (AGENTS.md section 5 (b)).
                                                _LOGGER.info(
                                                    "Google Home filter: device %s detected at a Google Home location, substituting with Home coordinates",
                                                    dev_id,
                                                )
                                                _LOGGER.debug(
                                                    "Google Home filter: %s (device %s) detected at '%s', substituting with Home coordinates",
                                                    dev_name,
                                                    dev_id,
                                                    semantic_name,
                                                )
                                                if (
                                                    "latitude" in replacement_attrs
                                                    and "longitude" in replacement_attrs
                                                ):
                                                    location["latitude"] = (
                                                        replacement_attrs.get(
                                                            "latitude"
                                                        )
                                                    )
                                                    location["longitude"] = (
                                                        replacement_attrs.get(
                                                            "longitude"
                                                        )
                                                    )
                                                if (
                                                    "radius" in replacement_attrs
                                                    and replacement_attrs.get("radius")
                                                    is not None
                                                ):
                                                    substitute_zone_accuracy(
                                                        location,
                                                        replacement_attrs["radius"],
                                                    )
                                            # Clear semantic name so HA Core's zone engine determines the final state.
                                            location["semantic_name"] = None
                                            semantic_replaced = True
                                location.pop("is_replayed", None)
                                # ------------------------------------------------------------------

                                if raw_semantic_name and not semantic_replaced:
                                    location["semantic_name"] = raw_semantic_name

                                # If we only got a semantic location, preserve previous coordinates.
                                # Use Phase 11 helper for the check
                                from .helpers.polling import (
                                    calculate_location_age_hours,
                                    get_age_log_level,
                                    should_preserve_previous_coordinates,
                                )

                                if should_preserve_previous_coordinates(location):
                                    prev = self._device_location_data.get(dev_id, {})
                                    if prev:
                                        location["latitude"] = prev.get("latitude")
                                        location["longitude"] = prev.get("longitude")
                                        # Carry the producer flag with the reused accuracy
                                        # so a preserved estimated fallback keeps its dashed
                                        # circle downstream instead of being treated as real.
                                        carry_reused_accuracy(location, prev)
                                        location["status"] = (
                                            "Semantic location; preserving previous coordinates"
                                        )

                                # Validate/normalize coordinates (and accuracy if present).
                                clear_metadata_only = (
                                    location.get("latitude") is not None
                                    or location.get("longitude") is not None
                                ) and location.get("metadata_only") is not True
                                self._persist_anchor_metadata(
                                    dev_id,
                                    location,
                                    clear_metadata_only=clear_metadata_only,
                                )
                                coords_ok = self._normalize_coords(
                                    location, device_label=dev_name
                                )
                                if coords_ok or location.get("semantic_name"):
                                    self._clear_missing_location_data(dev_id)
                                if not coords_ok:
                                    if not location.get("semantic_name"):
                                        self._note_missing_location_data(
                                            dev_id, dev_name
                                        )
                                    # Nothing to commit/update in cache
                                    # Strip any internal hint before dropping to avoid accidental exposure
                                    location.pop("_report_hint", None)
                                    continue

                                # Sanitize invariants + enrich fields (label, utc-string)
                                location = _sanitize_decoder_row(location)

                                if not self._apply_weighted_location_fusion(
                                    dev_id, location
                                ):
                                    continue

                                # Skip redundant fusion inside update_device_cache when reusing this payload.
                                location["_fusion_preapplied"] = True

                                # Age diagnostics - use Phase 11 helpers. Both age
                                # categories log at DEBUG: a stale location repeats on
                                # every poll and the record carries the device name, so
                                # it may not appear at INFO (AGENTS.md section 5 (b)).
                                wall_now = time.time()
                                last_seen = location.get("last_seen", 0)
                                age_hours = calculate_location_age_hours(
                                    last_seen, wall_now
                                )
                                if age_hours is not None:
                                    log_level, should_log = get_age_log_level(age_hours)
                                    if should_log and log_level == "info":
                                        _LOGGER.debug(
                                            "Using old location data for %s (age=%.1fh)",
                                            dev_name,
                                            age_hours,
                                        )
                                    elif should_log and log_level == "debug":
                                        _LOGGER.debug(
                                            "Using location data for %s (age=%.1fh)",
                                            dev_name,
                                            age_hours,
                                        )

                                # Commit via the shared cache helper when available;
                                # test doubles may stub this method, so fall back to a
                                # minimal cache write in that case.
                                from .main import (
                                    GoogleFindMyCoordinator as _CoordinatorClass,
                                )

                                helper = getattr(
                                    self.update_device_cache, "__func__", None
                                )
                                if helper is _CoordinatorClass.update_device_cache:
                                    self.update_device_cache(
                                        dev_id, location, source="poll"
                                    )
                                else:
                                    # Strip EVERY transient marker, not a list of the
                                    # ones that exist today: F-1 (supersede), Fund A
                                    # (the deferred anchor seed/consume) and the two
                                    # accuracy markers all arrived one at a time, and
                                    # each time the list here was correct until the next
                                    # one was added. Semantic divergence vs. the real
                                    # update_device_cache path stays as documented:
                                    # production pops AND applies the anchor intents
                                    # post-commit, this test-double fallback only strips
                                    # them and intentionally performs no anchor mutation.
                                    strip_transient_keys(location)
                                    location.setdefault("last_updated", wall_now)
                                    merged_location = (
                                        self._merge_with_existing_cache_row(
                                            dev_id, location
                                        )
                                    )
                                    self._device_location_data[dev_id] = merged_location
                                    # Third commit site, same rule: a newer position
                                    # makes a retained coarse fix obsolete.
                                    self._expire_coarse_fix(dev_id, merged_location)

                                self.increment_stat("polled_updates")
                                self._consecutive_timeouts = 0
                                _any_device_got_data = True

                                # Immediate per-device update for more responsive UI during long poll cycles.
                                # The cycle anchors its own answer at the end of the
                                # attempt (``_advance_poll_schedule``); anchoring it
                                # here on the answer time would stretch every gap by
                                # the duration of the request.
                                self.push_updated([dev_id], reset_baseline=False)

                            except TimeoutError as terr:
                                if self.is_fcm_connected:
                                    # The outer guard repeats unattended, so the INFO
                                    # record names the device by its id; the idle
                                    # diagnostics below carry the name at DEBUG
                                    # (AGENTS.md section 5 (b)).
                                    _LOGGER.info(
                                        "Poll timed out for device %s (FCM connected); ignoring error to keep status healthy",
                                        dev_id,
                                    )
                                    self._log_idle_poll_diagnostics(
                                        dev_id, dev_name, source="outer-timeout"
                                    )
                                    self.increment_stat("timeouts")
                                else:
                                    _LOGGER.info(
                                        "Location request timed out for device %s after %s seconds",
                                        dev_id,
                                        POLL_DEVICE_OUTER_TIMEOUT_S,
                                    )
                                    _LOGGER.debug(
                                        "Location request timeout for %s (device %s)",
                                        dev_name,
                                        dev_id,
                                    )
                                    self.increment_stat("timeouts")
                                    self._consecutive_timeouts += 1
                                    cycle_failed = True
                                    self.note_error(
                                        terr, where="poll_timeout", device=dev_name
                                    )
                                    # `last_exception` is first-come, but a credential
                                    # rejection holds it only PROVISIONALLY: the
                                    # mixed-cycle branch after the loop withdraws that
                                    # report once a sibling answers WITH CONTENT. Dropping
                                    # this report because the slot is taken would then
                                    # leave NOTHING: the coordinator update reports
                                    # success and every tracker stays available, although
                                    # `last_poll_result` says failed and this device never
                                    # answered at all.
                                    #
                                    # Overwriting the rejection instead would be wrong the
                                    # other way round, because whether the withdrawal
                                    # happens is only known AFTER the loop
                                    # (`cycle_content_proofs`). In a cycle without content
                                    # the rejection is the more specific diagnosis and the
                                    # cause of the running escalation, and it must stay.
                                    # So it is kept in a SECOND slot and handed over only
                                    # if the withdrawal really fires. Identity, not
                                    # truthiness: only the rejection THIS cycle booked
                                    # yields its place. The stale-owner-key and generic
                                    # branches below carry the same rule; the rejection's
                                    # own slot deliberately does not, because a rejection
                                    # must not displace anything.
                                    if last_exception is None:
                                        last_exception = UpdateFailed(
                                            f"Location request timed out for device {dev_id}",
                                            translation_domain=DOMAIN,
                                            translation_key="locate_timeout",
                                            translation_placeholders={
                                                "device_id": str(dev_id)
                                            },
                                        )
                                        last_exception.__cause__ = terr
                                    # INVARIANT, not a live condition: mutating
                                    # `last_exception is first_rejection_error` to
                                    # `first_rejection_error is not None` survives every
                                    # test, and measurably so -- `independent_error` is
                                    # only ever handed over by the withdrawal, and the
                                    # withdrawal itself demands that identity. The check
                                    # is kept because it states at the point of writing
                                    # what the second slot is FOR, and a later change to
                                    # the handover would otherwise silently widen it.
                                    elif (
                                        last_exception is first_rejection_error
                                        and independent_error is None
                                    ):
                                        independent_error = UpdateFailed(
                                            f"Location request timed out for device {dev_id}",
                                            translation_domain=DOMAIN,
                                            translation_key="locate_timeout",
                                            translation_placeholders={
                                                "device_id": str(dev_id)
                                            },
                                        )
                                        independent_error.__cause__ = terr
                            except SpotAuthPermanentError:
                                _LOGGER.warning(
                                    "Authentication failed for %s; triggering reauth flow.",
                                    dev_id,
                                )
                                _LOGGER.debug("Device %s is named %s", dev_id, dev_name)
                                self._set_auth_state(
                                    failed=True,
                                    reason=f"Auth failed during poll for {dev_name}: session invalid",
                                )
                                cycle_failed = True
                                self._last_poll_result = "failed"
                                self._consecutive_timeouts = 0
                                reauth_exc = ConfigEntryAuthFailed(
                                    "Google session invalid; re-authentication required"
                                )
                                reauth_exc.reauth_code = (
                                    ReauthReasonCode.SPOT_AUTH_PERMANENT
                                )
                                last_exception = reauth_exc
                                self._request_poll_reauth(reauth_exc)
                                return
                            except SpotApiEmptyResponseError:
                                _LOGGER.warning(
                                    "Authentication failed for %s; triggering reauth flow.",
                                    dev_id,
                                )
                                _LOGGER.debug("Device %s is named %s", dev_id, dev_name)
                                self._set_auth_state(
                                    failed=True,
                                    reason=f"Auth failed during poll for {dev_name}: session invalid",
                                )
                                cycle_failed = True
                                self._last_poll_result = "failed"
                                self._consecutive_timeouts = 0
                                reauth_exc = ConfigEntryAuthFailed(
                                    "Google session invalid; re-authentication required"
                                )
                                reauth_exc.reauth_code = (
                                    ReauthReasonCode.OWNER_KEY_EMPTY_RESPONSE
                                )
                                last_exception = reauth_exc
                                self._request_poll_reauth(reauth_exc)
                                return
                            except NovaAuthPermanentError as perm_err:
                                # Permanent auth failure (AAS token invalid) - immediate reauth
                                _LOGGER.error(
                                    "Permanent authentication failure for %s: %s. Re-authentication required.",
                                    dev_id,
                                    perm_err,
                                )
                                _LOGGER.debug("Device %s is named %s", dev_id, dev_name)
                                self._set_auth_state(
                                    failed=True,
                                    reason=f"Permanent auth failure for {dev_name}: credentials invalid",
                                )
                                cycle_failed = True
                                self._last_poll_result = "failed"
                                self._consecutive_timeouts = 0
                                self._consecutive_transient_auth_failures = 0
                                reauth_exc = ConfigEntryAuthFailed(
                                    "Google credentials invalid; re-authentication required"
                                )
                                reauth_exc.reauth_code = (
                                    ReauthReasonCode.NOVA_AUTH_PERMANENT
                                )
                                last_exception = reauth_exc
                                self._request_poll_reauth(reauth_exc)
                                return
                            except NovaAuthError as transient_err:
                                # Branch on the STATUS, never on the type. The transport
                                # raises this class for every non-retryable 4xx, so a
                                # device removed from the account fed the transient-auth
                                # counter and produced a re-auth prompt after exactly
                                # three cycles, with the sign-in intact the whole time.
                                # api.async_get_device_location passes such a status
                                # through rather than collapsing it to {}, precisely so
                                # this branch is the one that runs. A non-raising return
                                # would take the success path above, which used to clear
                                # the auth state and reset the counter before it looked
                                # at whether the result is empty; since that reset moved
                                # behind the empty guard it would clear nothing, which
                                # makes this branch the narrower of two guarantees rather
                                # than the only one.
                                if not is_credential_rejection(transient_err):
                                    _LOGGER.warning(
                                        "Client error (HTTP %s) for %s: %s. "
                                        "Skipping this device; the sign-in is not in question.",
                                        getattr(transient_err, "status", "unknown"),
                                        dev_id,
                                        transient_err,
                                    )
                                    _LOGGER.debug(
                                        "Device %s is named %s", dev_id, dev_name
                                    )
                                    self.note_error(
                                        transient_err,
                                        where="poll_client_error",
                                        device=dev_name,
                                    )
                                    # Recorded, but deliberately NOT account-wide.
                                    # ``cycle_failed`` and ``last_exception`` drive two
                                    # different things in the ``finally`` block:
                                    # ``cycle_failed`` only writes the
                                    # ``last_poll_result`` diagnostic attribute, while
                                    # ``last_exception`` drives
                                    # ``async_set_update_error`` -- and
                                    # ``GoogleFindMyEntity.available`` follows the
                                    # coordinator's ``last_update_success``. Setting it
                                    # here made ONE rejected tracker mark EVERY tracker
                                    # entity unavailable, and unlike a 5xx a device
                                    # deleted from the account never recovers, so the
                                    # outage repeated on every poll for as long as the
                                    # tracker stayed in the cached list. Trading a
                                    # spurious re-auth prompt for a permanent
                                    # availability outage is not a fix. So: keep
                                    # ``cycle_failed`` (the cycle really did not poll
                                    # every device) and leave ``last_exception`` to the
                                    # failures that are about the account. This and the
                                    # owner-key version gap branch further down are the
                                    # only branches here that set one without the other,
                                    # deliberately: every other one reports a condition
                                    # that says something about the account, these two
                                    # do not.
                                    cycle_failed = True
                                    cycle_rejected_devices += 1
                                    cycle_rejected_ids.add(dev_id)
                                    # Deliberately NOT touched HERE: the transient-auth
                                    # counter is neither raised nor reset. A client
                                    # rejection says nothing about the credentials in
                                    # either direction.
                                    # The neighbouring success path no longer treats a
                                    # non-raising return as proof that the credentials
                                    # work: it resets this counter and clears the auth
                                    # state only for a location WITH content, behind the
                                    # empty guard. An idle BLE tag therefore clears
                                    # nothing, and neither does a rejection that gets
                                    # here -- the raise in api.py keeps it off that path
                                    # entirely, which is one guarantee on top of the
                                    # other, not the only one left.
                                    # The all-rejected case is caught after the loop,
                                    # not here: whether a rejection is per-device or
                                    # account-wide is only knowable once every device
                                    # has been tried. Same reasoning as
                                    # _finalize_cycle_decrypt_state, which defers the
                                    # decrypt verdict for exactly that reason.
                                    continue

                                # Transient auth failure - may self-heal in subsequent poll cycles.
                                # Only trigger reauth after multiple consecutive failures.
                                #
                                # NOTHING IS DECIDED HERE. The device records that it was
                                # rejected; the cycle raises the streak and judges the
                                # threshold once, after every sibling has been asked. Two
                                # measured reasons, both from review:
                                #
                                # * Incrementing per device made two broken trackers worth
                                #   two cycles, so the threshold of three was crossed in
                                #   the middle of the second cycle and the number in the
                                #   user-facing message was not a cycle count.
                                # * Judging here returned from the cycle at once, so a
                                #   sibling that would have answered WITH CONTENT was
                                #   never asked. The same responses then produced opposite
                                #   verdicts depending on the order the devices happened
                                #   to sit in.
                                #
                                # The cause is recorded for every rejecting device, because
                                # the newest one is the useful one to show.
                                # Guarded on the ERROR, not on the name: `dev_name` comes
                                # from `dev.get("name", dev_id)` and is `None` for a device
                                # dict that carries an explicit `"name": None`. Guarding on
                                # the name would let a second rejection overwrite
                                # `first_rejection_error` while `last_exception` still holds
                                # the first, and both the second slot above and the
                                # withdrawal below compare by identity.
                                if first_rejection_error is None:
                                    first_rejecting_device = dev_name
                                    first_rejection_error = transient_err
                                self._last_transient_auth_error = str(transient_err)
                                # Marks the cycle, not the device: the post-loop reset
                                # only fires when NO device rejected, so an idle sibling
                                # cannot clear what this device just booked.
                                cycle_booked_transient_auth = True
                                cycle_rejecting_ids.add(dev_id)

                                # No count in this message on purpose: the streak is
                                # raised after the loop, so any number printed here would
                                # be the previous cycle's.
                                _LOGGER.warning(
                                    "Transient auth failure for %s: %s. "
                                    "Will retry in next poll cycle.",
                                    dev_id,
                                    transient_err,
                                )
                                _LOGGER.debug("Device %s is named %s", dev_id, dev_name)
                                cycle_failed = True
                                if last_exception is None:
                                    last_exception = transient_err
                                continue  # Try next device instead of aborting entire cycle
                            except ConfigEntryAuthFailed as auth_exc:
                                # A pre-converted ConfigEntryAuthFailed (e.g. raised directly
                                # by api.async_get_device_location on HTTP 401/403 or a
                                # permanent Nova auth failure) reaches here without going
                                # through the typed SpotAuth/NovaAuth handlers above. Mark
                                # auth failed and abort remaining devices. Start reauth
                                # directly instead of re-raising: this poll cycle runs as a
                                # fire-and-forget task, so a re-raise would never reach the
                                # awaited coordinator refresh and HA's reauth would not fire.
                                self._set_auth_state(
                                    failed=True,
                                    reason=f"Auth failed during poll for {dev_name}: {auth_exc}",
                                )
                                cycle_failed = True
                                self._last_poll_result = "failed"
                                self._consecutive_timeouts = 0
                                last_exception = auth_exc
                                self._request_poll_reauth(auth_exc)
                                return
                            except OwnerKeyVersionUnavailableError as gap_err:
                                # Owner-key version gap (issue #246): per tracker, never
                                # account-wide, possibly permanent. Keep cycle_failed (the
                                # cycle did not poll every device) but leave
                                # last_exception alone, exactly like the rejection branch
                                # above -- see the house rule there: a permanent gap must
                                # not mark every entity of the account unavailable on
                                # every poll. Must precede the StaleOwnerKeyError and
                                # DecryptionError handlers (it is a DecryptionError).
                                self.note_decrypt_failure(
                                    stale=False, error=gap_err, device=dev_name
                                )
                                cycle_had_owner_key_version_gap = True
                                cycle_failed = True
                                self._consecutive_timeouts = 0
                                continue
                            except StaleOwnerKeyError as stale_err:
                                # Per-tracker owner-key version mismatch (D2): an account-wide
                                # reauth would not help -- only this tracker is outdated. Log
                                # and keep polling other devices; do NOT touch the
                                # account-wide decrypt counter (no reauth storm).
                                self.note_decrypt_failure(
                                    stale=True, error=stale_err, device=dev_name
                                )
                                cycle_failed = True
                                cycle_had_stale_key = True
                                self._consecutive_timeouts = 0
                                # Queues behind a provisional rejection -- see the
                                # timeout branch above for the second slot.
                                if last_exception is None:
                                    last_exception = stale_err
                                elif (
                                    last_exception is first_rejection_error
                                    and independent_error is None
                                ):
                                    independent_error = stale_err
                                continue
                            except OwnerKeyLookupTransientError as owner_transient_err:
                                # Transient owner-key lookup miss (partial server response,
                                # network/gRPC failure). NOT a credential defect and NOT a
                                # DecryptionError, so it never reaches the account-wide
                                # reauth verdict (_finalize_cycle_decrypt_state). Treat it as
                                # an ordinary per-device skip: keep polling the other
                                # devices, do NOT advance the decrypt-failure counter and do
                                # NOT set cycle_decrypt_error. Must precede the
                                # DecryptionError handler; the explicit catch keeps a
                                # transient miss from aborting the whole cycle.
                                _LOGGER.debug(
                                    "Owner-key lookup for %s skipped (transient): %s",
                                    dev_name,
                                    owner_transient_err,
                                )
                                self._consecutive_timeouts = 0
                                continue
                            except DecryptionError as dec_err:
                                # Defer the cycle-failure bookkeeping (cycle_failed /
                                # last_exception) to the post-loop verdict in
                                # _finalize_cycle_decrypt_state. Whether this decrypt error
                                # fails the whole coordinator update depends on the
                                # cross-device outcome: a device-local own-report failure a
                                # sibling success refutes is benign and must NOT mark the
                                # cycle failed (otherwise a single offline device fails every
                                # poll), while a genuinely account-wide failure does. Only
                                # capture the representative error here -- a non-device-local
                                # failure (shared-key subclass or plain identity-key
                                # derivation failure) is kept over a co-occurring device-local
                                # own-report failure so the resolver's sibling-success
                                # downgrade cannot mask a genuine account-wide problem. The
                                # account-wide failure counter is still advanced exactly once
                                # after the loop, never per device, preserving the documented
                                # consecutive-cycle budget that gives the in-decrypt self-heal
                                # time to recover.
                                self._consecutive_timeouts = 0
                                cycle_decrypt_error = (
                                    self._prefer_account_wide_decrypt_error(
                                        cycle_decrypt_error, dec_err
                                    )
                                )
                                continue
                            except LocationRequestNotAcceptedError as not_accepted_err:
                                # The request never got past this integration's accept point, so
                                # this device produced no evidence in either direction --
                                # neither that the account is healthy nor that it is
                                # broken. It stays a PER-DEVICE skip: keep polling the
                                # siblings, record the miss, and leave the account-wide
                                # verdict to the post-loop guard. Recording
                                # `last_exception` here instead would make a single 5xx on
                                # a single tracker mark every entity of the account
                                # unavailable.
                                #
                                # The shape below is taken from the client-rejection
                                # branch above, deliberately and for the same reason:
                                # `cycle_failed` and `last_exception` drive two different
                                # things. `cycle_failed` only writes the
                                # `last_poll_result` diagnostic attribute, so the cycle
                                # stays honest about not having polled every device.
                                # `last_exception` drives `async_set_update_error` and
                                # with it entity availability, which is an account-wide
                                # claim this branch has no evidence for.
                                #
                                # Deliberately absent, each for its own measured reason:
                                #
                                # * NO `last_exception`. See above. The count feeds the
                                #   post-loop guard instead, which is the only place that
                                #   can see whether ANY device got through.
                                # * NO `_set_auth_state(failed=False)` and NO reset of
                                #   `_consecutive_transient_auth_failures`. Those sit on
                                #   the success path above and are skipped by construction
                                #   now that the raise sites exist. That skip IS the fix for
                                #   the counter being wiped by a 5xx on its way through;
                                #   re-doing the reset here would hand it straight back.
                                # * NO reset of `_consecutive_timeouts`. Measured before
                                #   the raise sites were armed: a failed request reached
                                #   the `if not location:` branch, which does NOT reset
                                #   that counter -- so leaving it alone here is what
                                #   preserves the behaviour, not what changes it. Resetting
                                #   it here would therefore not preserve current
                                #   behaviour but invent a health signal the request
                                #   never earned -- the same false-success reasoning this
                                #   change exists to remove. Nor is the counter a general
                                #   liveness mark to be refreshed by anything that ran:
                                #   it is incremented in exactly one place, the outer
                                #   timeout branch, and a refused request is not a
                                #   timeout. Its only consumer is the connectivity binary
                                #   sensor's attribute dict, so it feeds no verdict.
                                #   The sibling handlers here are NOT unanimous, which is
                                #   why their shape is a weak argument either way: eight
                                #   of the ten clear it unconditionally, `TimeoutError`
                                #   never does (it increments), and `NovaAuthError`
                                #   clears it on only one of its three exits.
                                _LOGGER.debug(
                                    "Location request for %s was not accepted (%s); "
                                    "skipping this device for this cycle",
                                    dev_name,
                                    not_accepted_err,
                                )
                                self._log_idle_poll_diagnostics(
                                    dev_id, dev_name, source="not-accepted"
                                )
                                cycle_failed = True
                                cycle_unaccepted_devices += 1
                                cycle_unaccepted_ids.add(dev_id)
                                continue
                            except Exception as err:
                                _LOGGER.error(
                                    "Failed to get location for %s: %s", dev_id, err
                                )
                                _LOGGER.debug("Device %s is named %s", dev_id, dev_name)
                                cycle_failed = True
                                self._consecutive_timeouts = 0
                                self.note_error(
                                    err, where="poll_exception", device=dev_name
                                )
                                # Queues behind a provisional rejection -- see the
                                # timeout branch above for the second slot.
                                if last_exception is None:
                                    last_exception = err
                                elif (
                                    last_exception is first_rejection_error
                                    and independent_error is None
                                ):
                                    independent_error = err
                            finally:
                                # Every tracker that got its turn moves its schedule,
                                # also after a failure or a refusal before the POST.
                                # A tracker skipped before its turn, or within the
                                # floor, keeps it.
                                if not floor_skipped:
                                    self._advance_poll_schedule(dev_id, prev_post_stamp)
                    finally:
                        self.async_update_listeners()
                        # After releasing the device lock: the locate button of
                        # this tracker reads a free lock. A new POST stamp starts
                        # the pause before the next tracker; ``purge_device`` may
                        # have removed the stamp meanwhile.
                        post_stamp = finite_or_none(
                            (getattr(self, "_locate_requested_mono", None) or {}).get(
                                dev_id
                            )
                        )
                        if post_stamp is not None and post_stamp != prev_post_stamp:
                            cycle_last_post_mono = post_stamp

                cycle_polled_devices = len(devices) - cycle_skipped_devices
                latest_verdicts = self._book_latest_poll_verdicts(
                    asked_ids={dev["id"] for dev in devices} - cycle_skipped_ids,
                    rejected_ids=cycle_rejected_ids,
                    not_accepted_ids=cycle_unaccepted_ids,
                    decrypted_ids=cycle_decrypted_ids,
                )
                _LOGGER.debug(
                    "Completed polling cycle for %d devices (%d skipped)",
                    cycle_polled_devices,
                    cycle_skipped_devices,
                )
                if (
                    cycle_booked_transient_auth
                    and not cycle_content_proofs
                    and not self._extend_transient_auth_round(cycle_rejecting_ids)
                ):
                    # The cycle rejected and held no proof to the contrary, and
                    # it starts a new round (``_extend_transient_auth_round``), so
                    # the streak grows by exactly one and the threshold is judged
                    # once, with every sibling already asked.
                    #
                    # `not cycle_content_proofs` is the part that makes the verdict
                    # independent of device order. A location WITH content clears
                    # the counter at its own site; if that happened anywhere in
                    # this cycle, raising the streak here would undo a proof the
                    # cycle actually holds, and whether it did would depend on
                    # which device answered first.
                    self._consecutive_transient_auth_failures += 1
                    self._transient_auth_round = set(cycle_rejecting_ids)
                    if (
                        self._consecutive_transient_auth_failures
                        >= _MAX_TRANSIENT_AUTH_FAILURES
                    ):
                        _LOGGER.error(
                            "Transient auth failure for %s persisted across %d poll cycles: %s. "
                            "Triggering re-authentication.",
                            first_rejecting_device,
                            self._consecutive_transient_auth_failures,
                            first_rejection_error,
                        )
                        self._set_auth_state(
                            failed=True,
                            reason=f"Auth failed for {first_rejecting_device} after {self._consecutive_transient_auth_failures} attempts",
                        )
                        cycle_failed = True
                        self._last_poll_result = "failed"
                        self._consecutive_timeouts = 0
                        reauth_exc = ConfigEntryAuthFailed(
                            f"Authentication failed after {self._consecutive_transient_auth_failures} attempts; re-authentication required"
                        )
                        reauth_exc.reauth_code = (
                            ReauthReasonCode.NOVA_AUTH_TRANSIENT_EXHAUSTED
                        )
                        last_exception = reauth_exc
                        self._request_poll_reauth(reauth_exc)
                        return
                    _LOGGER.debug(
                        "Poll cycle booked a credential rejection (%d/%d).",
                        self._consecutive_transient_auth_failures,
                        _MAX_TRANSIENT_AUTH_FAILURES,
                    )
                elif cycle_accepted_requests and (
                    cycle_content_proofs
                    or self._consecutive_transient_auth_failures <= 0
                    or self._weak_accept_breaks_round(cycle_weak_accept_ids)
                ):
                    # `cycle_content_proofs` is behaviour-neutral today and kept
                    # as an invariant: the content site zeroes the counter inside
                    # the loop and a rejection raises it only after the loop, so
                    # `<= 0` already holds whenever a location with content came
                    # in, and a mutation that drops the term kills no test. It
                    # states the rule for the day that site-local reset moves.
                    #
                    # A cycle asks only the trackers due at its wake-up. An empty
                    # answer of a tracker outside the open round says nothing
                    # about the rejected ones: when one cycle asked them all, the
                    # same answer stood next to the rejection and did not break
                    # the streak. Only an answer of a tracker in the round, or a
                    # location with content, breaks it.
                    #
                    # The cycle is not counted as a failing one -- either nothing
                    # rejected, or something rejected and a sibling answered WITH
                    # content, which the branch above lets win -- and at least one
                    # request was accepted. The streak is broken and the count
                    # goes with it, together with the stored cause.
                    #
                    # `cycle_accepted_requests` rather than
                    # `not cycle_booked_transient_auth` is what carries the mixed
                    # case here. A content-bearing device zeroes both fields at
                    # its own site, but a rejection processed AFTER it writes the
                    # cause back; without this branch the pair would end as
                    # (count 0, cause set) in one device order and (count 0, cause
                    # None) in the other, from identical answers. The diagnostic
                    # snapshot exports both fields, and a cause standing next to a
                    # zero count names a failure that is over. Both halves are load-bearing:
                    # without the second, a cycle in which every device timed
                    # out or hit a 5xx would count as a clean cycle and clear a
                    # budget on the strength of an outage. This is the
                    # counter's everyday reset source, and it deliberately sits
                    # on the same clock that increments it -- the device-list
                    # refresh runs on an independent cadence, and resetting from
                    # there starved the escalation at one ratio and escalated
                    # non-consecutive rejections at another.
                    #
                    # CYCLE-WIDE is the load-bearing part of THIS reset: the
                    # original defect was an idle BLE tag clearing the rejection
                    # its sibling had just booked in the same pass, and a
                    # per-device version here would hand that straight back. One
                    # per-device reset does survive, at the location-WITH-content
                    # site above, and it is kept on purpose because content is
                    # the one strong proof on this path. It used to make the end
                    # state depend on device order -- [rejection, content] ended
                    # at 0, [content, rejection] at 1 -- which is why the streak
                    # is now raised and judged once after the loop, gated on the
                    # cycle-wide content tally. Both orders now end at 0.
                    #
                    # The measured limit of the streak rule, stated instead of
                    # discovered later: "consecutive" is counted over cycles that
                    # carried information. A cycle in which every device timed
                    # out or hit a 5xx carries none, so it neither books nor
                    # breaks. Measured consequence on a single-device account:
                    # 403, timeout, 403, timeout, 403 yields 1, 1, 2, 2, 3 and
                    # does escalate, although the rejections were not adjacent.
                    # The alternative -- letting an outage break the streak --
                    # was rejected because it reintroduces the fault this whole
                    # change removes, absence of evidence used as evidence, and
                    # because three pinned tests state the opposite rule for the
                    # non-credential branches.
                    if self._consecutive_transient_auth_failures > 0:
                        _LOGGER.info(
                            "Poll cycle booked no credential rejection; clearing "
                            "%d transient auth failure(s).",
                            self._consecutive_transient_auth_failures,
                        )
                        self._consecutive_transient_auth_failures = 0
                    # Outside the guard above on purpose. In a mixed cycle the
                    # content site has already zeroed the count, and a rejection
                    # processed after it wrote the cause back -- so the count is
                    # 0 here while a cause still stands. The two fields are
                    # exported together and have to end together.
                    self._last_transient_auth_error = None
                    # The same reconciliation for the ACCOUNT-WIDE verdict, and
                    # it is a third field, not a repetition of the two above.
                    # The rejection branch sets `last_exception`, which is the
                    # sole driver of `async_set_update_error` in the `finally`
                    # below, and `GoogleFindMyEntity.available` follows the
                    # coordinator's `last_update_success`. In a mixed cycle that
                    # marked EVERY tracker unavailable although a sibling had
                    # answered WITH CONTENT in the same pass -- the one strong
                    # proof on this path, which this very branch has just
                    # accepted as proof for the counter. Accepting it for the
                    # counter and rejecting it for availability would be two
                    # verdicts from one cycle. The non-credential 4xx branch
                    # above already states this rule for its own case: keep
                    # `cycle_failed`, because the cycle really did not poll every
                    # device and the diagnostic attribute has to say so, and
                    # withdraw only the account-wide report.
                    #
                    # Identity rather than truthiness, so only the rejection THIS
                    # cycle booked is withdrawn. A timeout, a stale owner key or
                    # an account-wide decrypt failure may have got there first
                    # and stays: none of them is refuted by one device answering.
                    if (
                        first_rejection_error is not None
                        and last_exception is first_rejection_error
                    ):
                        # Hand the place over rather than empty it: a failure that
                        # had to queue behind this rejection is refuted by none of
                        # this, and dropping it here would report the cycle as a
                        # successful coordinator update.
                        last_exception = independent_error
                # No device's request was accepted: the cycle must surface.
                # Two counters, one verdict -- see their declaration above for
                # why they are not the same thing. Either way the device produced
                # no evidence, and when no device produced any, the coordinator
                # has nothing to report success about.
                #
                # Do NOT lean on the device list to catch this one layer up -- it
                # is a different RPC (`nbe_list_devices`) on its own clock:
                # DEVICE_LIST_POLL_INTERVAL is a fixed 300 s, checked on the
                # coordinator tick, while a cycle starts at the wake-up of a due
                # tracker (300 s to 86400 s per tracker), so most cycles reuse
                # the cached list. The first reason stands on its own either way.
                #
                # Read the check for exactly what it tests. The equality is over
                # the SUM, so a cycle in which one tracker was rejected and every
                # other one was refused by the server surfaces, while a cycle with
                # a single surviving sibling stays silent.
                #
                # What an empty sibling proves is NARROWER than it was, and
                # narrower than it is tempting to write. The transport failures
                # that used to flatten into `{}` now raise:
                # `location_request.py` turns the 5xx, the 429, the
                # `aiohttp.ClientError` and the generic Nova failure into
                # `LocationRequestNotAcceptedError` itself, so the `api.py`
                # handlers that return `{}` for those four no longer stand
                # between the failure and this loop, and the empty dict comes
                # from the no-location fallthrough (`api.py`, the bare `return {}` after
                # the "No location data for %s" debug), which sits
                # after the request.
                #
                # It does NOT prove that the request was accepted, and the guard
                # must not be read as if it did. Measured, four failures still
                # reach this loop as `{}`, because they are raised BEFORE the
                # outer handler that would convert them: an unregistered FCM
                # receiver provider (`RuntimeError`), a provider that returns
                # None (`RuntimeError`), a missing token cache
                # (`MissingTokenCacheError`), and a failure while binding the
                # lazily imported decrypt / eid-info modules (`ImportError` /
                # `AttributeError`) -- that binding sits above the `try`, unlike
                # the same import inside the FCM callback, which IS guarded. Four
                # modes in four clauses on purpose: grouping the two provider
                # guards into one is how a reader of this list, and then a
                # docstring quoting it, arrived at "three". All of them are flattened by `api.py`'s
                # `except RuntimeError` / `except Exception` arms. The first is
                # deliberate and documented there as a cold-boot race that retries
                # on the next cycle; turning it into an outage would report every
                # restart as one. The others are programming or packaging faults
                # rather than operating states. They are named here so the next
                # reader does not mistake this guard for exhaustive.
                #
                # That is also why the guard does NOT count empty siblings, and
                # why it does not need to. It is deliberately conservative: it
                # demands that EVERY device missed, so one surviving tracker is
                # enough to keep the account available -- and an unrecognised
                # failure makes it stay silent, never fire wrongly.
                #
                # Named because it is a real behaviour change and not a neutral
                # gap: BEFORE the raise sites existed, a cycle in which every
                # single request failed server-side reported `success` and left
                # every entity available with its cached position. The reference
                # case that must NOT flip with it is the healthy one --
                # `test_a_cycle_of_only_empty_results_still_reports_success` holds
                # idle BLE tags at `success`. The price of closing the gap is
                # accepted in the plan: on a single-device account one failed
                # request now takes that account's tracker unavailable for the
                # cycle. It is not only single-device accounts, and that is worth
                # stating rather than discovering: a forced cycle runs even
                # without a ready push transport, so an account whose FCM
                # registration fails for every device meets this guard at any
                # device count. No consecutive-cycle threshold is applied, because a
                # threshold without a field measurement would be a guessed
                # number; `_finalize_cycle_decrypt_state` is the pattern to copy
                # if flapping is ever observed. See
                # `PLAN_GFMY_EMPTY_RESULT_DISTINGUISHABLE`.
                #
                # `last_exception is None` is defence in depth here, and is
                # marked as such rather than left to look load-bearing: measured,
                # it cannot currently be False when the equality holds. Every
                # branch that sets `last_exception` (timeout, transient auth,
                # stale key, the broad handler) increments NEITHER counter, so
                # one of those devices already breaks the sum. A mutation that
                # deletes the term therefore turns no test red -- deliberately,
                # because writing a test for an unreachable state would only pin
                # the reasoning, not the behaviour. The term stays because the
                # obvious next edit is a branch that both counts and reports, and
                # then it is the difference between reporting the expired
                # credential and reporting the outage that hid it.
                # "Every device" means every tracker that may be asked, judged
                # on its latest answer (``_book_latest_poll_verdicts``), not the
                # trackers of this wake-up: those are often one, and a single
                # refused tracker must not take its healthy siblings unavailable.
                # The verdict surfaces only in a cycle that itself refused one.
                cycle_refused = bool(cycle_unaccepted_devices or cycle_rejected_devices)
                if (
                    cycle_refused
                    and latest_verdicts.every_refused
                    and latest_verdicts.not_accepted
                    and last_exception is None
                ):
                    last_exception = UpdateFailed(
                        f"No device's latest locate request was accepted "
                        f"({latest_verdicts.not_accepted} not accepted, "
                        f"{latest_verdicts.rejected} rejected)",
                        translation_domain=DOMAIN,
                        translation_key="locate_not_accepted",
                        translation_placeholders={
                            "not_accepted": str(latest_verdicts.not_accepted),
                            "rejected": str(latest_verdicts.rejected),
                        },
                    )
                # Every tracker was refused by name at its latest request: on the
                # rejections' own terms that is account-wide, so the cycle must
                # surface. Kept as
                # its own guard rather than folded into the sum above so the
                # reported message names the condition; the two are mutually
                # exclusive by construction, because this one requires the
                # unaccepted count to be zero.
                if (
                    cycle_refused
                    and latest_verdicts.every_refused
                    and not latest_verdicts.not_accepted
                    and last_exception is None
                ):
                    last_exception = UpdateFailed(
                        f"The latest locate request of every device "
                        f"({latest_verdicts.rejected}) was rejected by the server",
                        translation_domain=DOMAIN,
                        translation_key="locate_all_rejected",
                        translation_placeholders={
                            "rejected": str(latest_verdicts.rejected)
                        },
                    )
                # Resolve the cycle's decrypt verdict AND reconcile the cycle's
                # failure state with it in one place (positive proof dominates: a
                # sibling success refutes a single device's failure as account-wide).
                # A benign per-device downgrade neither escalates to reauth NOR marks
                # the coordinator update failed; a genuinely account-wide failure
                # surfaces and, at the consecutive-cycle threshold, escalates.
                # Owner-key version gaps resolved during this cycle retire their
                # Repairs issues first (issue #246).
                self._delete_resolved_owner_key_version_issues()
                cycle_failed, last_exception, reauth_exc = (
                    self._finalize_cycle_decrypt_state(
                        cycle_decrypt_error=cycle_decrypt_error,
                        cycle_had_successful_decrypt=cycle_had_successful_decrypt,
                        sibling_decrypted=latest_verdicts.decrypted,
                        cycle_had_stale_key=cycle_had_stale_key,
                        cycle_failed=cycle_failed,
                        last_exception=last_exception,
                        cycle_had_owner_key_version_gap=(
                            cycle_had_owner_key_version_gap
                        ),
                    )
                )
                if reauth_exc is not None:
                    self._last_poll_result = "failed"
                    self._request_poll_reauth(reauth_exc)
                    return
            finally:
                # Update scheduling baseline and clear flag, then push end snapshot.
                # Always advance the poll baseline to prevent high-frequency
                # forced-poll loops that bypass min_poll_interval. The baseline
                # is the end of the last cycle; the wake-up keeps
                # device_poll_delay after it.
                if force and not _any_device_got_data:
                    _LOGGER.debug(
                        "Forced poll returned no data; scheduling retry "
                        "after min_poll_interval (%ds).",
                        self.min_poll_interval,
                    )
                    self._schedule_short_retry(self.min_poll_interval)
                self._last_poll_mono = time.monotonic()
                self._persist_poll_anchors()
                self._is_polling = False
                self._async_rearm_poll_wake()
                self.safe_update_metric("last_poll_end_mono", time.monotonic())
                if cycle_failed:
                    self._last_poll_result = "failed"
                else:
                    self._last_poll_result = "success"
                # Always publish the full snapshot so cached devices remain visible
                ignored = self._get_ignored_set()
                # Use the latest remembered full list; filter ignored
                visible_devices = [
                    d
                    for d in (self._last_device_list or [])
                    if d.get("id") not in ignored
                ]
                end_snapshot = self._build_snapshot_from_cache(
                    self._with_cached_names(visible_devices), wall_now=time.time()
                )
                # Not ``async_set_updated_data``: it cancels the 60 s tick and
                # schedules it from now. Cycles that end less than a tick apart
                # would then hold the tick off for good, and with it the device
                # list, the presence and the button release.
                # ``getattr``: coordinators built in tests may have no data yet.
                # Like that method (and ``push_updated``), a cycle without an
                # error marks the data as current again after a failed tick;
                # a cycle with one leaves that to ``async_set_update_error``.
                # The end notifies even with an unchanged snapshot: the
                # notifications inside the cycle ran while ``_is_polling`` was
                # still set, and the polling sensor reads that flag.
                if end_snapshot != getattr(self, "data", None):
                    self.data = end_snapshot
                if not last_exception and not getattr(
                    self, "last_update_success", True
                ):
                    self.last_update_success = True
                self.async_update_listeners()
                self._schedule_eid_resolver_refresh()
                if last_exception:
                    self.async_set_update_error(last_exception)
