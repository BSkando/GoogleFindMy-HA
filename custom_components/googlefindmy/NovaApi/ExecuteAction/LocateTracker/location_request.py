# custom_components/googlefindmy/NovaApi/ExecuteAction/LocateTracker/location_request.py
#
#  GoogleFindMyTools - A set of tools to interact with the Google Find My API
#  Copyright © 2024 Leon Böttger. All rights reserved.
#
from __future__ import annotations

import asyncio
import logging
import traceback
from collections.abc import Awaitable, Callable
from importlib import import_module
from types import ModuleType
from typing import Any, Protocol, cast, runtime_checkable

import aiohttp
from cryptography.exceptions import InvalidTag

# Keep heavy/protobuf-related imports lazy (done inside functions/callbacks)
from custom_components.googlefindmy.Auth.token_cache import TokenCache
from custom_components.googlefindmy.const import (
    CACHE_KEY_CONTRIBUTOR_MODE,
    CACHE_KEY_LAST_MODE_SWITCH,
    CONTRIBUTOR_MODE_HIGH_TRAFFIC,
    CONTRIBUTOR_MODE_IN_ALL_AREAS,
    DEFAULT_CONTRIBUTOR_MODE,
    LOCATION_REQUEST_TIMEOUT_S,
)
from custom_components.googlefindmy.example_data_provider import get_example_data
from custom_components.googlefindmy.exceptions import MissingTokenCacheError

# NOTE: OwnerKeyLookupTransientError (from decrypt_locations) and
# SpotApiEmptyResponseError (from get_eid_info_request) are intentionally NOT
# imported at module scope. Both source modules are heavy protobuf/crypto
# dependencies with dedicated lazy getters (_import_decrypt_locations_module /
# _import_eid_info_module); a module-scope import would force them to load on
# startup/listing paths that never process a locate callback (AGENTS.md import
# deferral). They are resolved via getattr from the lazily imported modules at
# their two use sites (the FCM callback and the locate path below).
from custom_components.googlefindmy.NovaApi.ExecuteAction.nbe_execute_action import (
    create_action_request,
    serialize_action_request,
)
from custom_components.googlefindmy.NovaApi.nova_request import (
    HTTP_TOO_MANY_REQUESTS,
    NovaAuthError,
    NovaAuthPermanentError,
    NovaHTTPError,
    NovaRateLimitError,
    async_nova_request,
    is_credential_rejection,
)
from custom_components.googlefindmy.NovaApi.scopes import NOVA_ACTION_API_SCOPE
from custom_components.googlefindmy.NovaApi.util import generate_random_uuid
from custom_components.googlefindmy.SpotApi.spot_request import SpotAuthPermanentError

_LOGGER = logging.getLogger(__name__)


# Flow-position markers for ``LocationRequestNotAcceptedError``. This is a CLOSED
# set of POSITIONS in the request flow, never a cause taxonomy. Deciding what a
# failure MEANS is api.py's job: this module names the status in its log records
# but "still only re-raises -- it does not classify"
# (``custom_components/googlefindmy/AGENTS.md``, the paragraph on how this layer
# treats a Nova auth error).
# Six markers name a former ``return []`` reachable ONLY before the accept log
# line. The seventh, ``surfacing_before_accept``, belongs to the outer handler,
# whose own return sits AFTER that line; telling its two sides apart therefore
# needs a flag set AT the log line rather than a position in the file. That flag
# is ``request_accepted`` in ``get_location_data_for_device``. The set is enforced
# in both directions by ``test_the_stage_markers_are_a_closed_set``, which reads
# the raise sites out of the AST: a marker added here without a raise site fails
# it just as a raise site with an undeclared marker does.
LOCATION_REQUEST_NOT_ACCEPTED_STAGES: frozenset[str] = frozenset(
    {
        "no_fcm_token",
        "fcm_registration_failed",
        "rate_limited",
        "server_error",
        "network_error",
        "nova_request_failed",
        "surfacing_before_accept",
    }
)


class LocationRequestNotAcceptedError(Exception):
    """Raised when a locate request never got past this integration's accept point.

    "Accept point", not "the server": the marker is the ``Location request
    accepted`` line below, which this module writes once ``async_nova_request``
    returns without raising. It is an application-level judgement of this
    integration, not a place on the wire. Two of the seven stages prove the
    difference: ``rate_limited`` and ``server_error`` are raised FROM an HTTP 429
    and from an error status the server itself returned (a 5xx, or a 408 once
    retries are exhausted -- ``server_error`` carries ``e.status``), so the
    request did reach the server and the server did answer. Reading the class
    as "never dispatched" would give a future consumer pre-dispatch semantics
    that those two stages do not have.

    ``get_location_data_for_device`` returned ``[]`` for two states that have
    nothing in common: a request the server ACCEPTED that simply had nothing to
    report (no reporter in range -- the healthy idle outcome of a BLE tag), and
    a request that never got that far (no FCM token, a failed FCM registration,
    a 429, a 5xx, a network error, an unclassified Nova failure, or a surfacing
    error before the accept line). ``api.async_get_device_location`` mapped both
    to ``{}``, so both coordinator callers used to read every non-raising return
    as positive proof that the credentials work. This type carries the second state
    across the ``location_request.py`` boundary -- the layer that flattens it --
    instead of leaving it to be reconstructed downstream once the evidence is
    already gone.

    What it claims is a POSITION in the flow, not a CAUSE: the
    ``Location request accepted`` log line was not reached. That position cannot
    be read off the file layout, because the outer surfacing handler wraps the
    whole body and its own return sits AFTER the log line; it has to be read off
    a flag set AT the line. That flag is ``request_accepted``; the outer handler
    reads it to decide whether the failure it caught fell before or after the
    accept point.
    ``stage`` is a flow-position marker from one of two closed sets:
    ``LOCATION_REQUEST_NOT_ACCEPTED_STAGES`` for the tracker path, and
    ``PHONE_LOCATE_NOT_ACCEPTED_STAGES`` (``LocatePhone/phone_locate.py``) for
    phones without a canonical ID, raised from that module and from ``api.py``.
    Growing either into a cause taxonomy would break the classifier discipline
    this layer is held to.

    Base class is ``Exception`` deliberately, mirroring
    ``OwnerKeyLookupTransientError``, and explicitly NOT:

    * NOT ``RuntimeError``: the tree carries broad ``except RuntimeError`` blocks
      in over twenty places, ``api.py``'s locate path among them, and a base must
      not depend on every one of them being ordered correctly against a
      pass-through that a later edit might move or forget. (In ``api.py`` today
      the pass-throughs DO sit ahead of it, which is why ``DecryptionError`` --
      itself a ``RuntimeError`` -- survives there; that ordering is a property of
      the handler, not of the type, and is exactly what must not be relied on.)
      ``OwnerKeyLookupTransientError`` states the same reason for the same base.
    * NOT ``DecryptionError``: the coordinator's ``except DecryptionError``
      blocks route into the account-wide reauth verdict, but the credentials are
      presumed valid here -- a request that was not accepted says nothing about
      them.
    * NOT ``NovaError``/``NovaAuthError``: eleven ``try`` blocks name
      ``NovaAuthError`` in a handler (the count ``TestTheDocumentedExtentStaysTrue``
      derives from the AST, and it is that name it counts, not the base
      ``NovaError``, of which there are more). Eight carry a broad
      ``except Exception`` in the same block that would swallow the signal; the
      two sound-REQUEST handlers catch a fixed tuple with no broad fallback, so
      there it would propagate uncaught; the phone locate sender
      (``LocatePhone/phone_locate.py``) re-raises it ahead of a narrow
      ``except NovaError``, which would turn a new sibling class into the stage
      ``phone_request_failed`` without its status. Two opposite failure modes in
      one inheritance choice
      (AGENTS.md, the two-opposite-failure-modes paragraph).
    * NOT ``HomeAssistantError``: ``exceptions.py`` reserves that base for
      conditions that already ARE a finished user-facing message. Measured,
      ``coordinator/locate.py`` carries no ``except HomeAssistantError`` at all;
      its broad handler re-wraps whatever arrives into a new one. Inheriting it
      would therefore buy no routing, only a false promise about the message.

    Choosing the base is necessary but NOT sufficient, and reading it as
    sufficient is exactly how this change becomes inert: every broad
    ``except Exception`` on the path catches this type as well, because
    ``Exception`` IS the base. Measured, three sit on the raise path (the inner
    FCM handler and the outer surfacing handler in this module, and the handler
    in ``api.py`` before its ``return {}``) and two more downstream
    (the per-device handler in ``coordinator/polling.py`` and the one in
    ``coordinator/locate.py``). Every one of them needs an explicit
    ``except LocationRequestNotAcceptedError: raise`` -- or a dedicated branch --
    placed BEFORE it, and all five carry one. Deleting any of them, or moving it
    behind its broad neighbour, silently restores the empty result this type was
    introduced to replace; that is what the seam tests in
    ``tests/test_location_request_not_accepted.py`` exist to catch. The count and
    the ordering are not prose alone: ``TestTheDocumentedExtentStaysTrue`` in
    ``tests/test_nova_request.py`` derives both from the AST, so change the
    extent and this paragraph in the same commit. What it derives is the set of
    blocks that CARRY a guard -- a broad handler newly added on this path
    WITHOUT one never enters that set and leaves "all five carry one" quietly
    wrong, which is the direction the seam tests above cover instead.

    A SIXTH broad handler exists and deliberately has no guard:
    ``api._run_sync_helper`` flattens every exception to the caller's default, so
    the synchronous ``api.get_device_location`` still hands back ``{}`` for this
    signal too. That is the documented contract of the sync entry point rather
    than an oversight, and it is pinned as such by
    ``test_the_sync_wrapper_still_flattens_the_signal_to_an_empty_dict``. Counting
    it among the five would be wrong; leaving it out of the count without saying
    so would read as a completeness claim the path does not support. Its
    guardlessness is pinned too, and by the same AST rows in
    ``TestTheDocumentedExtentStaysTrue``: adding a guard there is a behaviour
    change at a public sync entry point, and it must not happen while this
    paragraph still says otherwise.

    One more handler sits a level UP rather than on the path: the cycle-level one
    in ``polling.py``'s update method turns anything escaping the per-device loop
    into an ``UpdateFailed`` for the WHOLE cycle, so the per-device branch must
    not re-raise. The base class only guarantees that no NARROW handler
    misroutes the signal along the way.

    The payload is ``stage`` plus an optional HTTP ``status`` -- carried wherever
    the failing layer knows one, measured today at exactly two sites: the server
    error, which reads it off ``NovaHTTPError.status``, and the rate limit, which
    has no such attribute and takes the transport's ``HTTP_TOO_MANY_REQUESTS``
    because 429 is definitional for that class.
    The device display name is deliberately absent: the raw name belongs at DEBUG
    (AGENTS.md Section 5 redaction, "Name@DEBUG"), and this message reaches
    user-facing records.
    """

    def __init__(self, *, stage: str, status: int | None = None) -> None:
        """Record the flow position and, for a server error, its HTTP status."""
        self.stage = stage
        self.status = status
        detail = (
            f"stage={stage}" if status is None else f"stage={stage}, status={status}"
        )
        super().__init__(f"Location request not accepted ({detail})")


def _format_cause_chain(exc: BaseException, *, max_depth: int = 8) -> str:
    """Render the full exception cause chain as a ``Type: msg -> Type: msg`` string.

    R9c: a single ``str(exc)`` only shows the outermost error, so a gRPC server
    detail nested two levels deep (surfacing -> SpotError -> GRPCError) is lost.
    Walk ``__cause__`` (explicit ``raise ... from``) and fall back to
    ``__context__`` (implicit chaining) so the structured diagnostic record carries
    the deepest server detail. Bounded depth and a seen-set guard against cycles.
    """
    parts: list[str] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and len(parts) < max_depth:
        if id(current) in seen:
            break
        seen.add(id(current))
        parts.append(f"{type(current).__name__}: {current}")
        current = current.__cause__ or current.__context__
    return " -> ".join(parts)


class _DecryptLocationsCallable(Protocol):
    async def __call__(
        self, device_update: Any, *, cache: TokenCache
    ) -> list[dict[str, Any]]:
        """Decrypt and normalize location updates."""


def _normalize_contributor_mode(mode: str | None) -> str:
    """Return a sanitized contributor mode string."""

    if isinstance(mode, str):
        normalized = mode.strip().lower()
        if normalized in (
            CONTRIBUTOR_MODE_HIGH_TRAFFIC,
            CONTRIBUTOR_MODE_IN_ALL_AREAS,
        ):
            return normalized
    return DEFAULT_CONTRIBUTOR_MODE


# -----------------------------------------------------------------------------
# FCM receiver provider (registered by integration setup; unloaded on teardown)
# -----------------------------------------------------------------------------
@runtime_checkable
class FcmReceiverProtocol(Protocol):
    """Defines the interface for the FCM receiver."""

    async def async_register_for_location_updates(
        self, device_id: str, callback: Callable[[str, str], None]
    ) -> str | None: ...
    async def async_unregister_for_location_updates(self, device_id: str) -> None: ...


def _import_deviceupdate_pb2() -> ModuleType:
    return import_module(
        "custom_components.googlefindmy.ProtoDecoders.DeviceUpdate_pb2"
    )


def _import_decoder_module() -> ModuleType:
    return import_module("custom_components.googlefindmy.ProtoDecoders.decoder")


def _import_decrypt_locations_module() -> ModuleType:
    return import_module(
        "custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.decrypt_locations"
    )


def _import_eid_info_module() -> ModuleType:
    return import_module(
        "custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices.get_eid_info_request"
    )


_fcm_receiver_state: dict[
    str,
    Callable[[str | None], FcmReceiverProtocol]
    | Callable[[], FcmReceiverProtocol]
    | None,
] = {"getter": None}
_FCM_ReceiverGetter: (
    Callable[[str | None], FcmReceiverProtocol]
    | Callable[[], FcmReceiverProtocol]
    | None
) = None


def register_fcm_receiver_provider(
    getter: Callable[[str | None], FcmReceiverProtocol]
    | Callable[[], FcmReceiverProtocol],
) -> None:
    """Register a callable returning the long-lived FCM receiver instance.

    The getter must return an initialized receiver exposing:
      - async_register_for_location_updates(device_id, callback) -> str | None
      - async_unregister_for_location_updates(device_id) -> None

    Args:
        getter: A callable that returns the singleton FCM receiver instance for
            an optional entry_id context.
    """
    _fcm_receiver_state["getter"] = getter


def unregister_fcm_receiver_provider() -> None:
    """Unregister the FCM receiver provider (called on integration unload)."""
    _fcm_receiver_state["getter"] = None


def _push_generation(
    fcm_receiver: FcmReceiverProtocol, entry_id: str | None
) -> int | None:
    """Return the receiver's push count for the entry channel; best effort.

    ``None`` when the receiver does not offer it (test doubles, older
    providers) or the lookup fails; the timeout then counts unconditionally.
    """
    try:
        getter = getattr(fcm_receiver, "dead_token_push_generation", None)
        if not callable(getter):
            return None
        value = getter(entry_id)
    except Exception as err:
        _LOGGER.debug("Silent-channel generation lookup failed: %s", type(err).__name__)
        return None
    return value if isinstance(value, int) else None


def _note_accepted_without_push(
    fcm_receiver: FcmReceiverProtocol,
    entry_id: str | None,
    push_generation: int | None = None,
) -> None:
    """Tell the receiver that an accepted request got no push; best effort.

    The method is not part of ``FcmReceiverProtocol``: receivers without it
    (test doubles, older providers) are skipped, and a failing detector never
    changes the outcome of the locate. ``push_generation`` is the value of
    ``_push_generation`` when the request started.
    """
    try:
        note = getattr(fcm_receiver, "note_accepted_without_push", None)
        if not callable(note):
            return
        note(entry_id, push_generation=push_generation)
    except Exception as err:
        _LOGGER.debug("Silent-channel detector signal failed: %s", type(err).__name__)


def create_location_request(
    canonic_device_id: str,
    fcm_registration_id: str,
    request_uuid: str,
    *,
    contributor_mode: str = DEFAULT_CONTRIBUTOR_MODE,
    last_mode_switch: int | None = None,
) -> str:
    """Build and serialize a LocateTracker action request.

    DeviceUpdate_pb2 is imported lazily here to avoid protobuf side effects
    at module import time (important inside Home Assistant).

    Args:
        canonic_device_id: The canonical ID of the target device.
        fcm_registration_id: The FCM token for push notifications.
        request_uuid: A unique identifier for this request. Required and
            non-blank: a locate is correlated to its push response through this
            value, so an empty one is a defect here, not a marker. (The sound
            builders use an empty value deliberately, for stop requests only;
            `create_action_request` cannot tell the two actions apart, so the
            rule belongs in each action-aware builder.)
        contributor_mode: Contributor preference ("high_traffic" or "in_all_areas").
        last_mode_switch: Epoch timestamp when the contributor mode last changed.

    Returns:
        A hex-encoded string representing the serialized protobuf message.

    Raises:
        ValueError: If `request_uuid` is missing or blank.
    """
    if not isinstance(request_uuid, str) or not request_uuid.strip():
        raise ValueError("request_uuid must be a non-empty string for a locate request")

    device_update_pb2 = _import_deviceupdate_pb2()

    normalized_mode = _normalize_contributor_mode(contributor_mode)
    if last_mode_switch is None or last_mode_switch <= 0:
        # Use 0 to request all available historical reports.  The previous
        # default of ``int(time.time())`` effectively told the server we just
        # subscribed, causing it to drop reports between polling intervals.
        last_mode_switch = 0

    action_request = create_action_request(
        canonic_device_id, fcm_registration_id, request_uuid=request_uuid
    )

    # Since ~2026-12-01 Google only serves crowdsourced (FMDN network) reports
    # to requesters whose requestMetadata.type is ANDROID_DEVICE, which is the
    # shape the Find Hub web app uses. A SPOT_DEVICE requester gets only the
    # tracker's own stale LAST_KNOWN report. scope.type stays SPOT_DEVICE: that
    # identifies the tracker; requestMetadata.type identifies who is asking.
    # See leonboe1/GoogleFindMyTools#127 and PR #128.
    action_request.requestMetadata.type = device_update_pb2.DeviceType.ANDROID_DEVICE

    action_request.action.locateTracker.lastHighTrafficEnablingTime.seconds = int(
        last_mode_switch
    )

    proto_mode_map = {
        CONTRIBUTOR_MODE_HIGH_TRAFFIC: device_update_pb2.SpotContributorType.FMDN_HIGH_TRAFFIC,
        CONTRIBUTOR_MODE_IN_ALL_AREAS: device_update_pb2.SpotContributorType.FMDN_ALL_LOCATIONS,
    }
    action_request.action.locateTracker.contributorType = proto_mode_map.get(
        normalized_mode,
        device_update_pb2.SpotContributorType.FMDN_ALL_LOCATIONS,
    )

    if _LOGGER.isEnabledFor(logging.DEBUG):
        # The requester type decides whether Google serves crowdsourced reports
        # (see the comment above). Log what was actually built, so a debug log
        # shows which request shape ran; the line is absent in older versions.
        _LOGGER.debug(
            "Locate request built: requester type %s, scope type %s, contributor type %s",
            device_update_pb2.DeviceType.Name(action_request.requestMetadata.type),
            device_update_pb2.DeviceType.Name(action_request.scope.type),
            device_update_pb2.SpotContributorType.Name(
                action_request.action.locateTracker.contributorType
            ),
        )

    # Convert to hex string
    hex_payload = serialize_action_request(action_request)

    return hex_payload


# -----------------------------------------------------------------------------
# Internal callback context and factory
# -----------------------------------------------------------------------------
class _CallbackContext:
    """Explicit context shared between the FCM callback and awaiting task.

    This class holds the state needed to pass data from the asynchronous FCM
    callback (which may run in a different thread) to the awaiting coroutine.

    Attributes:
        event: An asyncio.Event to signal that data has been received.
        data: The data payload received from the callback.
    """

    __slots__ = ("event", "data", "error")
    event: asyncio.Event
    data: list[dict[str, Any]] | None
    error: Exception | None

    def __init__(self) -> None:
        """Initialize the callback context."""
        self.event: asyncio.Event = asyncio.Event()
        self.data: list[dict[str, Any]] | None = None
        self.error: Exception | None = None


def _make_location_callback(  # noqa: PLR0915, PLR0913
    *,
    name: str,
    canonic_device_id: str,
    ctx: _CallbackContext,
    loop: asyncio.AbstractEventLoop,
    cache: TokenCache,
    cache_provider: Callable[[], TokenCache] | None = None,
) -> Callable[[str, str], None]:
    """Factory that creates an FCM callback bound to a context object.

    This function generates a callback that will be invoked by the FCM receiver
    when a location update is received.

    Design:
      - The receiver triggers this callback in a worker thread.
      - We parse in this thread and then hand off CPU-heavy/async work
        (decryption & normalization) to the main HA loop with
        `asyncio.run_coroutine_threadsafe(...)`.

    Args:
        name: The human-readable name of the device for logging.
        canonic_device_id: The canonical ID of the device to validate the response.
        ctx: The shared context object for signaling and data transfer.
        loop: The asyncio event loop of the main thread.
        cache_provider: The cache provider for this account (captured from context).

    Returns:
        A callback function suitable for the FCM receiver.
    """

    def location_callback(  # noqa: PLR0915
        response_canonic_id: str, hex_response: str
    ) -> None:
        """Processes the location update received via FCM."""
        try:
            # The raw protobuf payload is never logged (AGENTS.md section 5);
            # its length follows below, which is all a diagnostic needs.
            _LOGGER.debug("FCM callback triggered for %s, processing response", name)
            _LOGGER.debug("FCM response length: %d chars", len(hex_response))

            # Lazy imports inside callback (avoid protobuf import side effects during HA startup)
            try:
                decoder_module = _import_decoder_module()
                decrypt_module = _import_decrypt_locations_module()
                eid_info_module = _import_eid_info_module()
            except ImportError as import_error:
                # R6 (AGENTS.md Section 5): keep the raw device name out of the
                # user-facing ERROR; expose it at DEBUG only.
                _LOGGER.error(
                    "Failed to import decoder/decrypt functions in callback: %s",
                    import_error,
                )
                _LOGGER.debug("Decoder/decrypt import failed in callback for %s", name)
                ctx.data = cast(list[dict[str, Any]], [])
                ctx.event.set()
                return

            try:
                parse_device_update_protobuf = cast(
                    Callable[[str], Any],
                    getattr(decoder_module, "parse_device_update_protobuf"),
                )
                async_decrypt_location_response_locations = cast(
                    _DecryptLocationsCallable,
                    getattr(
                        decrypt_module,
                        "async_decrypt_location_response_locations",
                    ),
                )
                DecryptionError = cast(
                    type[Exception], getattr(decrypt_module, "DecryptionError")
                )
                StaleOwnerKeyError = cast(
                    type[Exception], getattr(decrypt_module, "StaleOwnerKeyError")
                )
                OwnerKeyLookupTransientError = cast(
                    type[Exception],
                    getattr(decrypt_module, "OwnerKeyLookupTransientError"),
                )
                SpotApiEmptyResponseError = cast(
                    type[Exception],
                    getattr(eid_info_module, "SpotApiEmptyResponseError"),
                )
            except AttributeError as import_error:
                # R6 (AGENTS.md Section 5): device name to DEBUG only.
                _LOGGER.error(
                    "Failed to load decoder/decrypt attributes in callback: %s",
                    import_error,
                )
                _LOGGER.debug(
                    "Decoder/decrypt attribute load failed in callback for %s", name
                )
                ctx.data = cast(list[dict[str, Any]], [])
                ctx.event.set()
                return

            # Parse the hex response in this worker thread
            try:
                device_update = parse_device_update_protobuf(hex_response)
            except Exception as parse_exc:
                # R6 (AGENTS.md Section 5): device name to DEBUG only.
                _LOGGER.error("Failed to parse device update: %s", parse_exc)
                _LOGGER.debug("Device update parse failed for %s", name)
                ctx.data = cast(list[dict[str, Any]], [])
                ctx.event.set()
                return

            # Validate canonic_id matches what we requested
            if response_canonic_id.lower() != canonic_device_id.lower():
                _LOGGER.warning(
                    "FCM callback received data for %s, but we requested %s. Ignoring.",
                    response_canonic_id,
                    canonic_device_id,
                )
                ctx.data = cast(list[dict[str, Any]], [])
                ctx.event.set()
                return

            async def _decrypt_and_store() -> None:
                """Asynchronous part of the callback to decrypt and store data."""
                unregister_cache_provider: Callable[[], None] | None = None
                if cache_provider is not None:
                    try:
                        nova_request_module = import_module(
                            "custom_components.googlefindmy.NovaApi.nova_request"
                        )
                        register_cache_provider = cast(
                            Callable[[Callable[[], TokenCache | None]], None],
                            getattr(nova_request_module, "register_cache_provider"),
                        )
                        unregister_cache_provider = cast(
                            Callable[[], None],
                            getattr(nova_request_module, "unregister_cache_provider"),
                        )
                        register_cache_provider(cache_provider)
                    except Exception as err:  # pragma: no cover - defensive
                        _LOGGER.debug(
                            "Failed to register cache provider for %s: %s", name, err
                        )
                try:
                    location_data: list[
                        dict[str, Any]
                    ] = await async_decrypt_location_response_locations(
                        device_update, cache=cache
                    )
                except (
                    StaleOwnerKeyError,
                    DecryptionError,
                    SpotApiEmptyResponseError,
                    SpotAuthPermanentError,
                    InvalidTag,
                ) as err:
                    # A per-device decryption/key failure (DecryptionError incl. its
                    # StaleOwnerKeyError subclass, or InvalidTag) is NOT, on its own,
                    # an account-wide crisis: a device whose own reports no longer
                    # decrypt (cause not measured; a phone powered off for days is
                    # an unconfirmed example) lands here while sibling devices
                    # decrypt fine. Log those as warnings
                    # -- the account-wide escalation is decided once per cycle by the
                    # coordinator's positive-proof-gated verdict
                    # (PollingOperations._resolve_cycle_decrypt_outcome), and its
                    # ERROR is emitted there via note_decrypt_failure, not per device
                    # here. Genuine session/auth failures
                    # (SpotApiEmptyResponseError, SpotAuthPermanentError) keep ERROR
                    # severity because they themselves drive reauth. ctx.error and
                    # the propagation are unchanged in every case.
                    # R6 (AGENTS.md Section 5): device name to DEBUG only; the
                    # visible record carries the failure and its cause.
                    if isinstance(
                        err, (SpotApiEmptyResponseError, SpotAuthPermanentError)
                    ):
                        _LOGGER.error("Failed to process location data: %s", err)
                    else:
                        _LOGGER.warning("Failed to process location data: %s", err)
                    _LOGGER.debug("Location data processing failed for %s", name)
                    ctx.error = err
                    ctx.event.set()
                    return
                except OwnerKeyLookupTransientError as err:
                    # A transient owner-key lookup miss (partial/trailers-only
                    # server response, transport failure, otherwise unclassified
                    # miss; presumed-valid credentials). This is NOT a credential
                    # defect, so it is logged at DEBUG and surfaced via ctx.error
                    # WITHOUT touching any counter -- the awaiting coroutine
                    # re-raises it so the coordinator sink performs a DEBUG skip.
                    # Catches the _OwnerKeyRederiveRequired subclass too (fail-safe).
                    _LOGGER.debug(
                        "Transient owner-key lookup miss for %s (%s): %s; "
                        "presumed valid credentials, will retry",
                        name,
                        type(err).__name__,
                        err,
                    )
                    ctx.error = err
                    ctx.event.set()
                    return
                except Exception as err:
                    # R6 (AGENTS.md Section 5): device name to DEBUG only.
                    _LOGGER.error(
                        "Unexpected error during async decryption (%s): %s",
                        type(err).__name__,
                        err,
                    )
                    _LOGGER.debug("Async decryption error for %s", name)
                    _LOGGER.debug("Traceback: %s", traceback.format_exc())
                    ctx.data = cast(list[dict[str, Any]], [])
                    ctx.event.set()
                    return
                finally:
                    if unregister_cache_provider is not None:
                        try:
                            unregister_cache_provider()
                        except Exception as err:  # pragma: no cover - defensive
                            _LOGGER.debug(
                                "Failed to unregister cache provider for %s: %s",
                                name,
                                err,
                            )

                if location_data:
                    _LOGGER.debug(
                        "Successfully decrypted %d location record(s) for %s",
                        len(location_data),
                        name,
                    )
                    # Attach normalized canonic_id for validation after wait
                    location_data[0]["canonic_id"] = response_canonic_id.lower()
                    ctx.data = location_data
                else:
                    # R6 (AGENTS.md Section 5): device name to DEBUG only.
                    _LOGGER.warning("No location data found after decryption")
                    _LOGGER.debug("No decrypted location data for %s", name)
                    ctx.data = cast(list[dict[str, Any]], [])
                ctx.event.set()

            # Hand off to the HA event loop; do not block this worker thread.
            asyncio.run_coroutine_threadsafe(_decrypt_and_store(), loop)

        except Exception as callback_error:
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            _LOGGER.error("Error processing FCM callback: %s", callback_error)
            _LOGGER.debug("FCM callback processing error for %s", name)
            _LOGGER.debug("FCM callback traceback: %s", traceback.format_exc())
            ctx.data = cast(list[dict[str, Any]], [])
            ctx.event.set()

    return location_callback


# -----------------------------------------------------------------------------
# Public API
# -----------------------------------------------------------------------------
async def get_location_data_for_device(  # noqa: PLR0912, PLR0913, PLR0915
    canonic_device_id: str,
    name: str,
    session: aiohttp.ClientSession | None = None,
    *,
    username: str | None = None,
    # Entry-scope extensions (all optional / backward compatible):
    token: str | None = None,
    cache_get: Callable[[str], Awaitable[Any]] | None = None,
    cache_set: Callable[[str, Any], Awaitable[None]] | None = None,
    refresh_override: Callable[[], Awaitable[str | None]] | None = None,
    namespace: str | None = None,
    cache: TokenCache | None = None,
    contributor_mode: str | None = None,
    last_mode_switch: int | None = None,
) -> list[dict[str, Any]]:
    """Get location data for a device (async, HA-compatible).

    Orchestrates:
    - Register a temporary callback with the FCM receiver,
    - Send the locate request via Nova,
    - Await the FCM-delivered response and decrypt it.

    Multi-entry safety
    ------------------
    - When `namespace` is provided (e.g., entry_id), **TTL metadata** is namespaced.
    - When `cache` is provided, `async_nova_request` will prefer that entry-local
      TokenCache for **username**, **token content**, and (if no `cache_get/set`
      overrides are provided) **TTL metadata** as well.

    Args:
        canonic_device_id: The canonical ID of the device to locate.
        name: The human-readable name of the device for logging purposes.
        session: An optional aiohttp.ClientSession to reuse for the Nova call.
        username: The username for the request.
        token: Optional, direct ADM token for flow-local validation.
        cache_get: Optional async getter for TTL/aux metadata.
        cache_set: Optional async setter for TTL/aux metadata.
        refresh_override: Optional async function to refresh a token in isolation.
        namespace: Optional entry-scoped namespace (e.g., config_entry.entry_id).
        cache: TokenCache providing entry-scoped username/token/metadata storage.
        contributor_mode: Contributor preference ("high_traffic" or "in_all_areas").
        last_mode_switch: Epoch timestamp when the contributor mode last changed.

    Returns:
        A list of dictionaries containing location data, or an empty list when the
        server ACCEPTED the request and no usable record came back. That covers a
        tag with nothing to report and an accepted request whose push never
        arrived within ``LOCATION_REQUEST_TIMEOUT_S`` (the receiver counts the
        latter per entry, see ``note_accepted_without_push``), but not only that:
        a failure after the accept line returns empty too -- the unexpected-device
        mismatch, anything
        the outer surfacing handler catches from there on, and every error the FCM
        callback absorbs on its own. What an empty list no longer means is "the
        request never got there"; that is what the exception below is for, and
        that is the whole of the distinction this function draws.

    Raises:
        LocationRequestNotAcceptedError: The request never got past this
            integration's accept point (no FCM token, failed FCM registration, 429,
            5xx, network
            error, an unclassified Nova failure, or a surfacing error before the
            accept line). Callers that only need a location may treat it as an
            empty result, but must not read it as proof that the credentials work.
        MissingTokenCacheError: No entry-scoped cache was supplied. A configuration
            defect, raised before any request is built.
        RuntimeError: No FCM receiver provider is registered, or it returned None.
            Likewise a programming/configuration defect rather than a locate outcome.
        NovaAuthError / NovaAuthPermanentError / SpotAuthPermanentError /
            SpotApiEmptyResponseError / DecryptionError / OwnerKeyLookupTransientError:
            re-raised unchanged; this layer still does not classify them.
    """
    _LOGGER.debug("Requesting location data for %s", name)

    # Fail hard on missing/misconfigured provider: this is a programming/config error.
    fcm_getter = _FCM_ReceiverGetter or _fcm_receiver_state["getter"]

    if fcm_getter is None:
        raise RuntimeError("FCM receiver provider has not been registered.")
    entry_id = getattr(cache, "entry_id", None) if cache else None
    try:
        fcm_receiver = cast(Callable[[str | None], FcmReceiverProtocol], fcm_getter)(
            entry_id
        )
    except TypeError:
        _LOGGER.debug(
            "FCM receiver provider does not accept entry context; retrying without entry_id."
        )
        fcm_receiver = cast(Callable[[], FcmReceiverProtocol], fcm_getter)()
    if fcm_receiver is None:
        raise RuntimeError("FCM receiver provider returned None.")

    registered = False
    # The accept line below is the only thing that tells an ACCEPTED request from
    # one that never got past it. The outer handler wraps the WHOLE body, so its own
    # return sits AFTER that line while the exceptions it catches come from both
    # sides of it -- the split has to be read off a flag set AT the line, never off
    # a position in the file (``custom_components/googlefindmy/AGENTS.md``, the
    # paragraph beginning "Where the resolution belongs is measured").
    request_accepted = False
    push_generation: int | None = None
    ctx = _CallbackContext()
    loop = asyncio.get_running_loop()

    if cache is None:
        raise MissingTokenCacheError()

    cache_ref = cache
    cache_provider: Callable[[], TokenCache] | None = None
    if cache_ref is not None:

        def _cache_provider() -> TokenCache:
            return cache_ref

        cache_provider = _cache_provider

    resolved_namespace = namespace if namespace is not None else (entry_id or "")

    async def _cache_get_raw(key: str) -> Any:
        getter = getattr(cache_ref, "async_get_cached_value", None)
        if callable(getter):
            return await getter(key)
        fallback = getattr(cache_ref, "get", None)
        if callable(fallback):
            result = fallback(key)
            if asyncio.iscoroutine(result):
                return await result
            return result
        return None

    async def _cache_set_raw(key: str, value: Any) -> None:
        setter = getattr(cache_ref, "async_set_cached_value", None)
        if callable(setter):
            await setter(key, value)
            return
        fallback = getattr(cache_ref, "set", None)
        if callable(fallback):
            result = fallback(key, value)
            if asyncio.iscoroutine(result):
                await result

    # Build cache accessors, preferring entry-local namespacing when provided.
    ns_get: Callable[[str], Awaitable[Any]] | None = cache_get
    ns_set: Callable[[str, Any], Awaitable[None]] | None = cache_set

    if resolved_namespace and (cache_get is None or cache_set is None):
        ns_prefix = f"{resolved_namespace}:"

        if ns_get is None:

            async def _ns_get(key: str) -> Any:
                return await _cache_get_raw(f"{ns_prefix}{key}")

            ns_get = _ns_get

        if ns_set is None:

            async def _ns_set(key: str, value: Any) -> None:
                await _cache_set_raw(f"{ns_prefix}{key}", value)

            ns_set = _ns_set
    else:
        if ns_get is None:
            ns_get = _cache_get_raw
        if ns_set is None:
            ns_set = _cache_set_raw

    if ns_get is None or ns_set is None:
        raise RuntimeError("Cache accessors could not be initialized.")

    mode = _normalize_contributor_mode(contributor_mode)
    resolved_last_mode_switch: int | None = (
        int(last_mode_switch)
        if isinstance(last_mode_switch, (int, float)) and last_mode_switch > 0
        else None
    )

    try:
        cached_mode = await ns_get(CACHE_KEY_CONTRIBUTOR_MODE)
    except Exception as err:  # pragma: no cover - defensive logging
        _LOGGER.debug("Failed to load contributor mode from cache: %s", err)
        cached_mode = None

    if contributor_mode is None and isinstance(cached_mode, str):
        mode = _normalize_contributor_mode(cached_mode)
    elif contributor_mode is not None:
        try:
            await ns_set(CACHE_KEY_CONTRIBUTOR_MODE, mode)
        except Exception as err:  # pragma: no cover - defensive logging
            _LOGGER.debug("Failed to persist contributor mode override: %s", err)

    if resolved_last_mode_switch is None:
        try:
            cached_switch = await ns_get(CACHE_KEY_LAST_MODE_SWITCH)
        except Exception as err:  # pragma: no cover - defensive logging
            _LOGGER.debug("Failed to load contributor mode timestamp: %s", err)
        else:
            if isinstance(cached_switch, (int, float)) and cached_switch > 0:
                resolved_last_mode_switch = int(cached_switch)

    if resolved_last_mode_switch is None:
        resolved_last_mode_switch = 0

    try:
        await ns_set(CACHE_KEY_LAST_MODE_SWITCH, resolved_last_mode_switch)
    except Exception as err:  # pragma: no cover - defensive logging
        _LOGGER.debug("Failed to persist contributor mode timestamp: %s", err)

    # Bind the decryption / eid-info exception types locally: this module imports
    # decrypt_locations and get_eid_info_request lazily (see the _import_* helpers)
    # to avoid heavy protobuf/crypto imports at module scope, so these names are
    # not available at module scope. They are used below to surface auth-fatal
    # stale-key failures and transient/empty-response misses instead of swallowing
    # them into an empty result.
    decrypt_module = _import_decrypt_locations_module()
    eid_info_module = _import_eid_info_module()
    DecryptionError = cast(type[Exception], getattr(decrypt_module, "DecryptionError"))
    OwnerKeyLookupTransientError = cast(
        type[Exception], getattr(decrypt_module, "OwnerKeyLookupTransientError")
    )
    SpotApiEmptyResponseError = cast(
        type[Exception], getattr(eid_info_module, "SpotApiEmptyResponseError")
    )

    try:
        # Generate request UUID
        request_uuid = generate_random_uuid()

        # Register the callback with the shared receiver
        try:
            _LOGGER.debug("Registering FCM location updates for %s...", name)
            callback = _make_location_callback(
                name=name,
                canonic_device_id=canonic_device_id,
                ctx=ctx,
                loop=loop,
                cache=cache_ref,
                cache_provider=cache_provider,
            )
            fcm_token = await fcm_receiver.async_register_for_location_updates(
                canonic_device_id, callback
            )
            if not fcm_token:
                # ``async_register_for_location_updates`` has already logged a
                # specific WARNING naming the exact cause (missing canonical id,
                # no coordinator, unavailable client/token, or a fail-closed
                # reconnect that never reached STARTED). Re-stating a hard-coded
                # closed set of causes here was misleading: the list was
                # incomplete and, when the real cause was the reconnect/STARTED
                # timeout, actively pointed at the wrong thing. A second ERROR
                # also overstated a self-healing, fail-closed outcome that the
                # next poll recovers from. Defer to that authoritative record and
                # keep the raw device name at DEBUG only (R6, AGENTS.md Section 5
                # redaction; mirrors the outer surfacing handler below).
                _LOGGER.warning(
                    "Manual locate skipped: no FCM token available "
                    "(see the preceding warning for the specific cause)",
                )
                _LOGGER.debug("No push registration for %s; skipping this locate", name)
                # No exception to chain from: the register call returned a falsy
                # token rather than raising, so ``from`` would have nothing to
                # attach. The stage marker IS the whole cause here.
                raise LocationRequestNotAcceptedError(stage="no_fcm_token")
            registered = True
            push_generation = _push_generation(fcm_receiver, entry_id)
            _LOGGER.debug(
                "FCM registration ready for %s (length %d)", name, len(fcm_token)
            )
        except LocationRequestNotAcceptedError:
            # The no-FCM-token branch above raises INSIDE this try body, so the
            # broad handler below would catch the signal and flatten it right back
            # into the empty result this change exists to tell apart. ``Exception``
            # is its base by design (see the class docstring), which is precisely
            # why the base cannot buy this and an explicit re-raise must sit ahead
            # of every broad handler on the path.
            raise
        except Exception as fcm_error:
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            _LOGGER.error("FCM registration failed: %s", fcm_error)
            _LOGGER.debug("FCM registration failed for %s", name)
            _LOGGER.debug("FCM registration traceback: %s", traceback.format_exc())
            raise LocationRequestNotAcceptedError(
                stage="fcm_registration_failed"
            ) from fcm_error

        # Create location request payload
        hex_payload = create_location_request(
            canonic_device_id,
            fcm_token,
            request_uuid,
            contributor_mode=mode,
            last_mode_switch=resolved_last_mode_switch,
        )

        # Send location request to Google API (async; HA session preferred if provided)
        _LOGGER.debug("Sending location request to Google API for %s", name)
        try:
            _ = await async_nova_request(
                NOVA_ACTION_API_SCOPE,
                hex_payload,
                username=username,
                session=session,
                token=token,
                cache_get=ns_get,
                cache_set=ns_set,
                refresh_override=refresh_override,
                namespace=resolved_namespace,
                cache=cache_ref,  # pass entry-scoped TokenCache through
            )
        except asyncio.CancelledError:
            raise
        except NovaRateLimitError as e:
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            _LOGGER.warning("Rate limited while requesting location: %s", e)
            _LOGGER.debug("Rate limited while requesting location for %s", name)
            # Measured: ``NovaRateLimitError`` carries ``detail`` but no ``status``
            # attribute -- the status is definitional for the class ("Raised on 429
            # rate-limiting errors after retries"), so it comes from the transport's
            # own constant rather than from a getattr that would silently yield None.
            raise LocationRequestNotAcceptedError(
                stage="rate_limited", status=HTTP_TOO_MANY_REQUESTS
            ) from e
        except NovaHTTPError as e:
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            _LOGGER.warning(
                "Server error (%s) while requesting location: %s", e.status, e
            )
            _LOGGER.debug("Server error while requesting location for %s", name)
            raise LocationRequestNotAcceptedError(
                stage="server_error", status=e.status
            ) from e
        except NovaAuthError as e:
            # Re-raise auth errors so api.py can convert to ConfigEntryAuthFailed
            # and trigger re-authentication flow. Previously this was swallowed,
            # causing users to see only "No location data" without re-auth prompt.
            # This layer still does not classify -- api.py decides between
            # ConfigEntryAuthFailed and an ordinary empty result. The records
            # below must not pre-empt that decision, though: the class covers
            # every non-retryable 4xx, so calling a 404 an authentication error
            # contradicted the very line api.py logs a moment later. Both the
            # WARNING and the DEBUG record are branched; naming only one of them
            # would leave the same false claim standing in the other channel.
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            if is_credential_rejection(e):
                _LOGGER.warning("Authentication error while requesting location: %s", e)
                _LOGGER.debug(
                    "Authentication error while requesting location for %s", name
                )
            else:
                _LOGGER.warning(
                    "Client error (HTTP %s) while requesting location: %s",
                    getattr(e, "status", "unknown"),
                    e,
                )
                _LOGGER.debug("Client error while requesting location for %s", name)
            raise
        except aiohttp.ClientError as e:
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            _LOGGER.warning("Network/client error while requesting location: %s", e)
            _LOGGER.debug("Network/client error while requesting location for %s", name)
            raise LocationRequestNotAcceptedError(stage="network_error") from e
        except Exception as e:
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            _LOGGER.error("Nova API request failed: %s", e)
            _LOGGER.debug("Nova API request failed for %s", name)
            raise LocationRequestNotAcceptedError(stage="nova_request_failed") from e

        # For this RPC the server often returns HTTP 200 with empty body (FCM delivers the data).
        _LOGGER.debug("Location request accepted for %s; awaiting FCM data", name)
        # Everything from here on is an ACCEPTED request. An empty result below is
        # the healthy idle outcome of a BLE tag, and the outer handler must stop
        # calling it "not accepted" from this point.
        request_accepted = True

        # Wait efficiently for FCM callback to signal completion
        timeout = LOCATION_REQUEST_TIMEOUT_S
        _LOGGER.debug("Waiting for location response for %s", name)
        try:
            await asyncio.wait_for(ctx.event.wait(), timeout=timeout)
        except TimeoutError:
            # The RPC delivers data asynchronously via FCM, and nothing arrived
            # within the window. Not a fault of this request, and not always the
            # idle tag it was once taken for: on a healthy push channel every
            # accepted request was answered by a push in the measurement of
            # 2026-11-14 (10 of 10, n = 1 account), even for a tracker with no
            # location to report. A run of these on one entry points at a push
            # token Google no longer delivers to; the receiver counts them and
            # re-registers the token once (``note_accepted_without_push``).
            # DEBUG only: the coordinator reports a device that stays silent once
            # at INFO (Home Assistant quality-scale rule log-when-unavailable),
            # so this line must not duplicate it.
            _LOGGER.debug(
                "No location response received for %s (timeout: %ss)", name, timeout
            )
            _note_accepted_without_push(fcm_receiver, entry_id, push_generation)
            # Deliberately still an empty return: the server ACCEPTED this request
            # and nothing arrived within the window. This is the very outcome
            # LocationRequestNotAcceptedError exists to keep distinguishable from a
            # request that never got PAST THIS LINE -- raising here would re-merge
            # them. (Past this line, not "never arrived": a 429 and a 5xx did
            # arrive and were answered.)
            return []

        if ctx.error:
            if isinstance(ctx.error, SpotApiEmptyResponseError):
                raise ctx.error
            if isinstance(ctx.error, SpotAuthPermanentError):
                raise ctx.error
            # A transient owner-key lookup miss recorded by the decrypt callback
            # (base Exception, NOT a DecryptionError) must propagate so the
            # coordinator sink can perform a DEBUG skip without a counter touch.
            # This is the only real arrival path for the transient type (AP3 records
            # it on ctx.error); the broad outer ``except Exception`` would otherwise
            # swallow it into an empty result.
            if isinstance(ctx.error, OwnerKeyLookupTransientError):
                raise ctx.error
            # A stale/incompatible shared key (SharedKeyMismatchError /
            # SharedKeyMissingError) or a per-tracker stale owner key
            # (StaleOwnerKeyError) is an auth-fatal crypto condition, not a
            # transient miss. Surface it so the API layer and coordinator can
            # escalate to a reauth flow (or a per-tracker repair issue) instead of
            # silently returning no location. DecryptionError covers all subclasses.
            if isinstance(ctx.error, DecryptionError):
                raise ctx.error

        data = ctx.data or []
        if data and data[0].get("canonic_id", "").lower() == canonic_device_id.lower():
            _LOGGER.debug("Successfully received location data for %s", name)
            return data
        if not data:
            _LOGGER.debug("No location data found for %s after decryption", name)
        else:
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            _LOGGER.warning(
                "Received location data for an unexpected device; ignoring."
            )
            _LOGGER.debug("Unexpected-device mismatch in locate flow for %s", name)
        # Also unchanged, and for the branch above only half by right: the request
        # was accepted, so it is out of this plan's scope by definition. But the
        # ``else`` arm is a FAILURE, not an idle outcome -- data arrived for the
        # wrong device. It escapes only because the line drawn here is
        # accepted-versus-not-accepted, not healthy-versus-failed
        # (``custom_components/googlefindmy/AGENTS.md``: "not every empty result
        # after the log is benign either").
        return []

    except asyncio.CancelledError:
        # An outer poll timeout can cancel the request while it waits here, so
        # this path can run unattended: name the device by its canonical id at
        # INFO and keep the display name at DEBUG (AGENTS.md section 5 (b)).
        _LOGGER.info("Location request cancelled for device %s", canonic_device_id)
        _LOGGER.debug(
            "Location request cancelled for %s (device %s)", name, canonic_device_id
        )
        raise
    except SpotAuthPermanentError:
        raise
    except SpotApiEmptyResponseError:
        # Bubble up auth failures so the coordinator can trigger reauth.
        raise
    except NovaAuthPermanentError:
        # Permanent auth failure (AAS token invalid) - must re-raise for immediate reauth.
        raise
    except NovaAuthError:
        # Re-raise so api.py can handle appropriately: it, not this layer, tells
        # a credential rejection from a rejected request. The second half of this
        # note used to say transient errors are tracked by the coordinator. That
        # holds for a credential rejection only -- api.py passes a
        # non-credential 4xx on to its callers, whose branches skip the counter
        # deliberately.
        raise
    except DecryptionError:
        # Auth-fatal crypto failure surfaced from ctx.error above: must propagate so
        # the coordinator can escalate (reauth or per-tracker repair). The broad
        # `except Exception` below would otherwise swallow it back into an empty
        # result -- that swallow is the original bug this fix removes.
        raise
    except OwnerKeyLookupTransientError:
        # Symmetry with ``except DecryptionError`` above: a transient owner-key miss
        # surfacing through the outer try-body must propagate to the coordinator sink
        # (DEBUG skip, no counter touch) instead of being swallowed by the broad
        # ``except Exception`` into ``return []``.
        raise
    except LocationRequestNotAcceptedError:
        # Second and last swallow guard. Six of the seven raise sites are inside
        # this try body, so without it the broad handler below would catch the
        # signal and hand back the empty result again -- and worse, the branch at
        # the end of that handler would re-wrap it under ``surfacing_before_accept``,
        # discarding the stage that named the real position.
        raise
    except Exception as e:
        # R6 (AGENTS.md Section 5 redaction): the raw device display name must not
        # leak into a user-facing WARNING/ERROR. Surface only the error type and
        # cause chain here; keep the name at DEBUG only (Name@DEBUG, PR #1129). This
        # path handles a single device, so there is no meaningful index to report.
        # R9c: include the FULL cause chain (Type: msg -> Type: msg) so a gRPC
        # server detail nested two levels deep (surfacing -> SpotError -> GRPCError)
        # survives instead of being overwritten by the outermost ``str(exc)``.
        _LOGGER.error(
            "Error requesting location (%s): %s",
            type(e).__name__,
            _format_cause_chain(e),
        )
        _LOGGER.debug("Location request failure detail for %s", name)
        _LOGGER.debug("Traceback: %s", traceback.format_exc())
        # Both records above stay on BOTH sides of the branch: they are the R6 and
        # R9c diagnostics, and which side of the accept line the failure fell on
        # says nothing about whether the operator needs them.
        if not request_accepted:
            # This handler wraps the whole body, so its position in the file cannot
            # tell the two sides apart -- only the flag can. Anything reaching here
            # before the accept line failed with that flag unset, and it is the flag
            # alone that decides non-acceptance versus an empty result. What the
            # signal then claims is a position at THIS integration's accept point,
            # never one on the wire (see the class docstring).
            raise LocationRequestNotAcceptedError(
                stage="surfacing_before_accept"
            ) from e
        return []
    finally:
        # Clean up - unregister callback only (receiver lifecycle is owned by integration)
        try:
            if registered:
                await fcm_receiver.async_unregister_for_location_updates(
                    canonic_device_id
                )
        except Exception as cleanup_error:
            # R6 (AGENTS.md Section 5): device name to DEBUG only.
            _LOGGER.warning("Error during FCM unregister: %s", cleanup_error)
            _LOGGER.debug("FCM unregister failed for %s", name)


if __name__ == "__main__":
    # CLI invocation will fail unless an external provider is registered; kept for parity.

    class _CliTokenCache:
        """Minimal in-memory TokenCache shim for CLI experiments."""

        def __init__(self) -> None:
            self.entry_id = "cli"
            self._values: dict[str, Any] = {}

        async def async_get_cached_value(self, key: str) -> Any:
            return self._values.get(key)

        async def async_set_cached_value(self, key: str, value: Any) -> None:
            self._values[key] = value

    # Same reason as the interactive CLI in `nbe_list_devices.py`: a request that
    # never got past this integration's accept point raises, and an uncaught raise
    # here would end this experiment on a traceback whose top frame is an
    # implementation detail. The exit code is deliberately non-zero -- unlike the
    # interactive loop there is no next prompt to return to, and a script wrapping
    # this must be able to tell "no location" from "the request was not accepted".
    try:
        asyncio.run(
            get_location_data_for_device(
                get_example_data("sample_canonic_device_id"),
                "Test",
                cache=cast(TokenCache, _CliTokenCache()),
            )
        )
    except LocationRequestNotAcceptedError as not_accepted:
        print(str(not_accepted))
        raise SystemExit(1) from not_accepted
