# custom_components/googlefindmy/NovaApi/ExecuteAction/LocateTracker/decrypt_locations.py
#  GoogleFindMyTools - A set of tools to interact with the Google Find My API
#  Copyright © 2024 Leon Böttger. All rights reserved.
#
from __future__ import annotations

# ruff: noqa: PLR0911, PLR0912, PLR0915
import asyncio
import datetime
import hashlib
import hmac
import logging
import math
import time
from collections.abc import Sequence
from importlib import import_module
from itertools import zip_longest
from typing import TYPE_CHECKING, Any, Literal, cast

from cryptography.exceptions import InvalidTag
from google.protobuf.unknown_fields import UnknownFieldSet

from custom_components.googlefindmy import get_proto_decoder
from custom_components.googlefindmy.Auth.adm_token_retrieval import (
    is_non_retryable_auth_kind,
)
from custom_components.googlefindmy.Auth.username_provider import username_string
from custom_components.googlefindmy.const import (
    MAX_ACCEPTED_LOCATION_FUTURE_DRIFT_S,
    MAX_PARSED_TIMESTAMP_FUTURE_DRIFT_S,
)
from custom_components.googlefindmy.FMDNCrypto._lazy_crypto import get_aesgcm_class
from custom_components.googlefindmy.FMDNCrypto.curve_profile import SECP160R1, SECP256R1
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    EIK_LENGTH,
    MEASURED_COMPONENT_ROWS,
    derive_component_key,
)
from custom_components.googlefindmy.FMDNCrypto.foreign_report_errors import (
    ForeignReportAuthError,
    ForeignReportStructureError,
    UnsupportedCurveError,
)
from custom_components.googlefindmy.FMDNCrypto.foreign_tracker_cryptor import (
    ForeignDecryptResult,
    decrypt_foreign_report,
)
from custom_components.googlefindmy.FMDNCrypto.mcu_utils import (
    flip_bits,
    is_mcu_tracker,
)
from custom_components.googlefindmy.FMDNCrypto.sha import calculate_truncated_sha256
from custom_components.googlefindmy.KeyBackup.cloud_key_decryptor import (
    EIK_GCM_TOTAL_LEN,
    decrypt_aes_gcm,
    decrypt_eik,
)
from custom_components.googlefindmy.KeyBackup.shared_key_retrieval import (
    SharedKeyUnavailableError,
    async_get_shared_key,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.decrypted_location import (
    WrappedLocation,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.foreign_reading_tracker import (
    FOREIGN_READING_TRACKER,
    DeviceKey,
    foreign_device_key,
)
from custom_components.googlefindmy.proto3_defaults import (
    is_unset_number,
    proto3_number_or_none,
)
from custom_components.googlefindmy.ProtoDecoders.decoder import (
    _first_canonic_id,
    canonic_id_entries,
    parse_device_update_protobuf,
    trackable_components_of,
)
from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices.get_eid_info_request import (
    SpotApiEmptyResponseError,
    async_get_eid_info,
)
from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices.get_owner_key import (
    OwnerKeyInfo,
    VaultOwnerKeyLookup,
    async_get_owner_key,
    async_get_vault_owner_key,
    claim_owner_key_spot_refresh,
    confirm_owner_key_spot_refresh,
    end_owner_key_version_gap,
    owner_key_spot_refresh_confirmed,
    record_owner_key_version_gap,
    record_owner_key_version_resolved,
)
from custom_components.googlefindmy.SpotApi.spot_request import SpotError
from custom_components.googlefindmy.unknown_field_tree import log_unknown_fields
from google.protobuf.message import DecodeError, Message

if TYPE_CHECKING:
    from custom_components.googlefindmy.Auth.token_cache import TokenCache
    from custom_components.googlefindmy.ProtoDecoders.DeviceUpdate_pb2 import (
        DeviceRegistration as DeviceRegistrationMessage,
    )
    from custom_components.googlefindmy.ProtoDecoders.DeviceUpdate_pb2 import (
        DeviceUpdate as DeviceUpdateMessage,
    )
else:
    DeviceRegistrationMessage = Any
    DeviceUpdateMessage = Any

DeviceRegistration = DeviceRegistrationMessage
DeviceUpdateProto = DeviceUpdateMessage

_LAT_MIN = -90.0
_LAT_MAX = 90.0
_LON_MIN = -180.0
_LON_MAX = 180.0
_MICROSECONDS_THRESHOLD = 1e15
_MILLISECONDS_THRESHOLD = 1e12
_MIN_VALID_EPOCH_S = 946684800.0  # 2000-01-01

_LOGGER = logging.getLogger(__name__)
# Soft limit to avoid pathological payloads; large batches are unusual and heavy.
_MAX_REPORTS: int = 500

# Strict length of Ephemeral Identity Key (bytes). Paper and ecosystem practice expect 32 bytes.
_EIK_LEN: int = 32
# Heuristic threshold suggesting encryptedUserSecrets holds structured data rather than a raw key blob.
# Moto Tag payloads can legitimately exceed the smaller legacy cutoff, so tolerate larger blobs before
# raising a diagnostic warning.
_STRUCTURED_PAYLOAD_LEN_THRESHOLD: int = 256

# -------------------------------------------------------------------------
# EIK Cache (Performance Optimization)
# -------------------------------------------------------------------------
# Cache decrypted **FMDN Ephemeral Identity Keys (EIK)** to avoid expensive
# AES-GCM operations on every location request.
#
# IMPORTANT TERMINOLOGY:
# - EIK (Ephemeral Identity Key) = FMDN master secret for location decryption
#   and owner-specific operations (recovery_key, ringing_key, tracking_key are
#   derived from this). This is what we cache here.
# - IRK (Identity Resolving Key) = BLE-specific key for resolving resolvable
#   private addresses (Bluetooth Core Spec). NOT cached here and NOT used by
#   this integration.
#
# The EIK never changes unless the device is re-paired or the owner key
# version is rotated.
#
# Cache key: SHA-256 hash of (encrypted_identity_key + owner_key_version + flip_state)
# Cache value: Decrypted EIK bytes (32 bytes)
#
# Thread-safety: Access occurs only on the HA event loop (single-threaded),
# so no explicit locking is required.
# -------------------------------------------------------------------------
_eik_cache: dict[str, bytes] = {}
_eik_cache_stats = {"hits": 0, "misses": 0}


def _get_eik_cache_key(
    encrypted_identity_key: bytes, owner_key_version: int, flip_state: bool
) -> str:
    """Generate a stable cache key for the EIK.

    Args:
        encrypted_identity_key: The encrypted EIK blob.
        owner_key_version: The owner key version from device registration.
        flip_state: Whether the bit-flip quirk is applied.

    Returns:
        A hex string cache key (SHA-256 hash).
    """
    # Combine encrypted key, version, and flip state to ensure cache invalidation
    # on key rotation or quirk detection changes
    combined = (
        encrypted_identity_key
        + owner_key_version.to_bytes(4, "big")
        + (b"\x01" if flip_state else b"\x00")
    )
    return hashlib.sha256(combined).hexdigest()


def clear_eik_cache() -> None:
    """Clear the entire EIK cache (e.g., on integration reload or E2EE reset)."""
    _eik_cache.clear()
    _LOGGER.debug("EIK cache cleared (all entries)")


def invalidate_eik_cache_for_key(
    encrypted_identity_key: bytes, owner_key_version: int
) -> int:
    """Invalidate all cached EIK entries for a specific encrypted identity key.

    Called when every key-relevant encrypted report in a poll cycle fails
    MAC/InvalidTag authentication (key-neutral foreign reports do not count), which suggests the cached decrypted EIK is stale (e.g., after
    key rotation, re-pairing, or E2EE reset). Whether the failure is actually
    persistent is decided by the stateful callers (coordinator poll verdict / FCM
    callback), not here: this helper only drops the cache so the next poll
    re-derives the key.

    Returns:
        The number of entries removed.
    """
    removed = 0
    for do_flip in (False, True):
        flipped_blob = flip_bits(encrypted_identity_key, do_flip)
        cache_key = _get_eik_cache_key(flipped_blob, owner_key_version, do_flip)
        if cache_key in _eik_cache:
            del _eik_cache[cache_key]
            removed += 1
    if removed:
        _LOGGER.info(
            "Invalidated %d EIK cache entries (version=%s) after authentication "
            "failures this cycle; the next poll re-derives the key",
            removed,
            owner_key_version,
        )
    return removed


def get_eik_cache_stats() -> dict[str, int]:
    """Return current cache statistics (for diagnostics)."""
    return {
        "hits": _eik_cache_stats["hits"],
        "misses": _eik_cache_stats["misses"],
        "size": len(_eik_cache),
    }


# -------------------------------------------------------------------------
# AAD Envelope Unwrap (matches eid_resolver pattern)
# -------------------------------------------------------------------------
_AESGCM_NONCE_LEN = 12


def _try_unwrap_aesgcm_envelope(
    envelope: bytes, wrapping_key: bytes, device_id: str | None
) -> bytes | None:
    """Try AES-GCM envelope unwrap with AAD (device_id as registry_id).

    Some trackers use an AES-GCM envelope format where the encrypted identity
    key includes Additional Authenticated Data (AAD). The standard decrypt_eik
    (without AAD) fails with InvalidTag for these. This mirrors the fallback in
    eid_resolver._unwrap_aesgcm_envelope.
    """
    if device_id is None or len(envelope) <= _AESGCM_NONCE_LEN:
        return None
    try:
        AESGCM = get_aesgcm_class()
        nonce = envelope[:_AESGCM_NONCE_LEN]
        ciphertext = envelope[_AESGCM_NONCE_LEN:]
        return AESGCM(wrapping_key).decrypt(nonce, ciphertext, device_id.encode())
    except Exception:  # noqa: BLE001
        return None


def _extract_canonic_id(device_update_protobuf: Any) -> str | None:
    """Extract the first canonical ID from a DeviceUpdate protobuf."""
    try:
        canonic_ids = device_update_protobuf.deviceMetadata.identifierInformation.canonicIds.canonicId
        for cid in canonic_ids:
            val = getattr(cid, "id", None)
            if isinstance(val, str) and val:
                return val
    except Exception:  # noqa: BLE001
        pass
    return None


def _listed_canonic_id(device_update_protobuf: Any) -> str | None:
    """Return the first canonical ID as the device list reads it, by type.

    Differs from ``_extract_canonic_id`` for a Fast Pair entry, whose id the
    list takes from another field. Names the tracker in the version-gap
    register, which is compared with the device list.
    """
    try:
        for cid in canonic_id_entries(device_update_protobuf.deviceMetadata):
            if isinstance(cid.id, str) and cid.id:
                return cid.id
    except Exception:  # noqa: BLE001 - an unreadable entry names no tracker
        return None
    return None


def _get_common_pb2() -> Any:
    """Return the Common_pb2 module lazily."""

    return get_proto_decoder("Common_pb2")


# Own-report diagnostics: bytes are read into the field-less ``Empty`` message,
# the reader ``unknown_field_tree`` uses, so no varint code of our own is
# needed. Through ``import_module`` because the vendored stubs under
# ``google/protobuf/`` do not declare ``empty_pb2``.
_EMPTY_MESSAGE: type[Message] = cast(
    type[Message], import_module("google.protobuf.empty_pb2").Empty
)
# Entries shown per level; a longer level ends in ``+N``. Bounds the DEBUG
# line for a pathological field, real ones carry a handful of entries.
_WIRE_SHAPE_MAX_ENTRIES = 32
_WIRE_TYPE_VARINT = 0
_WIRE_TYPE_FIXED64 = 1
_WIRE_TYPE_LEN = 2
_WIRE_TYPE_FIXED32 = 5


def _wire_items(raw: bytes, *, descend: bool) -> str | None:
    """Entries of one level as ``number:wiretype:length``, ``None`` if unparsable."""
    holder = _EMPTY_MESSAGE()
    try:
        holder.ParseFromString(raw)
    except DecodeError:
        return None
    fields = list(UnknownFieldSet(holder))
    occurrences: dict[int, int] = {}
    for field in fields:
        occurrences[field.field_number] = occurrences.get(field.field_number, 0) + 1
    seen: dict[int, int] = {}
    items: list[str] = []
    for field in fields[:_WIRE_SHAPE_MAX_ENTRIES]:
        number = field.field_number
        label = str(number)
        if occurrences[number] > 1:
            label = f"{number}[{seen.get(number, 0)}]"
            seen[number] = seen.get(number, 0) + 1
        wire_type = field.wire_type
        if wire_type == _WIRE_TYPE_VARINT:
            items.append(f"{label}:v")
        elif wire_type == _WIRE_TYPE_LEN:
            data = bytes(field.data)
            item = f"{label}:{wire_type}:{len(data)}"
            if descend and data:
                inner = _wire_items(data, descend=False)
                if inner is not None:
                    item += f"[{inner}]"
            items.append(item)
        elif wire_type == _WIRE_TYPE_FIXED64:
            items.append(f"{label}:{wire_type}:8")
        elif wire_type == _WIRE_TYPE_FIXED32:
            items.append(f"{label}:{wire_type}:4")
        else:
            items.append(f"{label}:{wire_type}")
    if len(fields) > _WIRE_SHAPE_MAX_ENTRIES:
        items.append(f"+{len(fields) - _WIRE_SHAPE_MAX_ENTRIES}")
    return ",".join(items)


def _wire_shape(raw: bytes, *, descend: bool = True) -> str:
    """Return the wire structure of ``raw``: total length, then its entries.

    Per entry ``number:wiretype:length``; a varint shows ``v`` and no value.
    A length-delimited entry that parses as a message gets its own entries in
    brackets, one level deep and no deeper; repeated numbers are indexed
    (``2[0]``, ``2[1]``). Never a value, never a byte. Raises no
    ``Exception``: bytes that do not parse give ``unparsable(len=N)``, input
    without a length gives ``unparsable``. A ``BaseException`` such as
    ``KeyboardInterrupt`` propagates.
    """
    try:
        size = len(raw)
    except Exception:  # noqa: BLE001 - a diagnostic must not break decryption
        return "unparsable"
    try:
        items = _wire_items(raw, descend=descend)
    except Exception:  # noqa: BLE001 - a diagnostic must not break decryption
        items = None
    if items is None:
        return f"unparsable(len={size})"
    return f"len={size}{{{items}}}"


def _time_reading(raw: bytes) -> str | None:
    """Read ``raw`` as ``Common_pb2.Time``; ISO-8601 UTC only if seconds > 0."""
    if not raw:
        return None
    try:
        reading = _get_common_pb2().Time()
        reading.ParseFromString(raw)
        seconds = int(reading.seconds)
        if seconds <= 0:
            return None
        return datetime.datetime.fromtimestamp(seconds, tz=datetime.UTC).isoformat()
    except Exception:  # noqa: BLE001 - a diagnostic must not break decryption
        return None


def _field_shape(value: Any) -> str:
    """Wire structure of one registration field; ``absent`` if not set.

    A value for which ``bytes(value)`` fails gives ``unreadable``, so a broken
    field stays distinguishable from a missing one. Raises no ``Exception``.
    From a parsed message the value is exactly ``bytes``; an ``int`` passed
    directly would be read as ``bytes(n)``, that is ``n`` zero bytes.
    """
    if value is None:
        return "absent"
    try:
        raw = bytes(value)
    except Exception:  # noqa: BLE001 - a diagnostic must not break decryption
        return "unreadable"
    return _wire_shape(raw)


def _field_time(value: Any) -> str | None:
    """Field ``value`` read as ``Common_pb2.Time``; ``None`` otherwise."""
    if value is None:
        return None
    try:
        raw = bytes(value)
    except Exception:  # noqa: BLE001 - a diagnostic must not break decryption
        return None
    return _time_reading(raw)


def _own_report_structure(
    registration: Any,
) -> tuple[bool, str, str, str | None, str]:
    """Structure of the registration fields the own-report diagnostics shows.

    Returns ``(f14, f29, f33, f33_as_time, secrets)``. Fields are taken by
    number from ``ListFields()``; a field that is not set reads ``absent``.
    The secrets container holds key material, so it is shown one level only.
    Raises no ``Exception`` for a parsed message: ``ListFields()`` then yields
    ``int`` field numbers and exactly ``bytes`` for fields 29 and 33 (measured
    with protobuf 7.36.1, implementations ``upb`` and ``python``; root
    ``AGENTS.md``, section X, "Protobuf runtime"). An object built by hand and
    passed directly may raise. Fields 29 and 33 show ``unreadable`` when
    ``bytes(value)`` fails; if ``ListFields()`` itself fails, every field reads
    ``absent``, and so does the container when it cannot be serialized.
    """
    try:
        by_number = {fd.number: value for fd, value in registration.ListFields()}
    except Exception:  # noqa: BLE001 - a diagnostic must not break decryption
        by_number = {}
    f29 = by_number.get(29)
    f33 = by_number.get(33)
    container = by_number.get(19)
    try:
        container_bytes = container.SerializeToString() if container else None
    except Exception:  # noqa: BLE001 - a diagnostic must not break decryption
        container_bytes = None
    return (
        # ``is True``: the identity test cannot raise, unlike ``bool(value)``.
        by_number.get(14) is True,
        _field_shape(f29),
        _field_shape(f33),
        _field_time(f33),
        _wire_shape(container_bytes, descend=False)
        if container_bytes is not None
        else "absent",
    )


def _get_device_update_pb2() -> Any:
    """Return the DeviceUpdate_pb2 module lazily."""

    return get_proto_decoder("DeviceUpdate_pb2")


# ---- Exceptions (specific, compatible via RuntimeError) -----------------------
class DecryptionError(RuntimeError):
    """Raised when decryption fails for reasons other than stale owner key."""


class StaleOwnerKeyError(DecryptionError):
    """Raised when the tracker was encrypted with an older owner key version.

    Per-tracker condition: a single tracker still encrypts reports with an
    owner-key version that is no longer current. An account-wide re-auth does NOT
    fix it; the tracker must be removed and re-paired. Kept distinct from the
    account-wide shared-key failures below so the coordinator can escalate each
    differently (per-tracker repair issue vs. ConfigEntryAuthFailed).
    """


OwnerKeyRemedy = Literal["login", "vault", "report"]


class OwnerKeyVersionUnavailableError(DecryptionError):
    """Raised when the tracker needs an owner-key version that is not available.

    Issue #246: the tracker reports ``ownerKeyVersion`` N, Spot serves an older
    version and the bundle field ``owner_key_versions`` holds no entry for N that
    opens the tracker's identity key. Neither a stale tracker (it is newer, not
    older) nor an account-wide shared-key failure, so it inherits from neither
    class. ``remedy`` names the fix: ``login`` (fresh secrets bundle), ``vault``
    (the vault lacks N) or ``report`` (the bundle's key of N opens but does not
    fit this tracker). The message carries numbers only, never keys, blobs,
    domains or the username.
    """

    def __init__(
        self,
        *,
        required_version: int,
        current_version: int | None,
        bundle_versions: tuple[int, ...],
        remedy: OwnerKeyRemedy,
    ) -> None:
        self.required_version = required_version
        self.current_version = current_version
        self.bundle_versions = bundle_versions
        self.remedy: OwnerKeyRemedy = remedy
        super().__init__(
            f"Owner key version {required_version} not available (Spot serves "
            f"version {current_version}, bundle holds {len(bundle_versions)} "
            f"version(s), remedy={remedy})"
        )


class SharedKeyMismatchError(DecryptionError):
    """Raised when the shared key cannot decrypt the owner key (AES-GCM InvalidTag).

    Account-wide: the bundle's shared key is stale or incompatible with the
    server-side owner key. Only a fresh secrets.json obtained via the interactive
    browser flow can fix this; force_refresh of the owner key cannot, because the
    shared key itself is the wrong one.
    """


class SharedKeyMissingError(DecryptionError):
    """Raised when the shared key is absent or empty (incomplete bundle import).

    Account-wide: the secrets.json did not provide a usable shared key. A complete
    re-import / fresh secrets.json is required.
    """


class OwnerKeyInvalidError(DecryptionError):
    """Raised when the LOCALLY stored owner key is structurally invalid.

    Account-wide credential defect, NOT a transient miss: the owner key was
    obtained from the local cache/credentials but is missing, malformed (not a
    valid hex/base64 key), or has the wrong length. Retrying can never repair such
    a deterministic local defect, so it must surface as a reauth-worthy
    ``DecryptionError`` (a fresh secrets.json is required), exactly like the
    shared-key failures above.

    Kept a DISTINCT ``DecryptionError`` subclass (NOT ``OwnerKeyLookupTransientError``)
    so the failure class name is diagnosable in logs and the coordinator routes it
    to the account-wide reauth path instead of swallowing it as a transient lookup
    miss. Contrast ``OwnerKeyLookupTransientError`` (base ``Exception``), which is
    reserved for partial/trailers-only server responses, transport failures and
    otherwise unclassified misses where the credentials are presumed valid.
    """


class OwnReportIdentityMismatchError(DecryptionError):
    """Raised when a device's OWN server reports all fail authentication.

    Device-local condition: none of THIS device's own reports authenticated with
    the identity key candidates tried, and the same call produced no usable
    network fix. The cause is not measured; unconfirmed examples are a phone
    powered off for days or a re-paired device. When a sibling decrypts in the
    same cycle, or did at its latest automatic request, the account keys are
    proven healthy, so the coordinator
    downgrades this to a per-device warning instead of prompting for
    re-authentication.

    Kept a DISTINCT subclass so the coordinator's sibling-success downgrade applies
    ONLY here. Every OTHER ``DecryptionError`` -- identity-key derivation failures
    (account-wide owner/shared key, e.g. "Identity key decryption failed.") and the
    explicit shared-key subclasses -- stays on the account-wide reauth path, so a
    new raise-site fails safe (escalates) rather than being silently suppressed.
    """


class OwnerKeyLookupTransientError(Exception):
    """Raised when the owner-key lookup did not complete for a transient reason.

    Base class is ``Exception`` deliberately, NOT ``DecryptionError`` and NOT
    ``RuntimeError``: a partial/trailers-only server response, a network/gRPC
    transport failure or any otherwise unclassified owner-key retrieval miss is a
    TRANSIENT condition, not a credential defect. Because it is not a
    ``DecryptionError`` it is never caught by the coordinator's
    ``except DecryptionError`` blocks and never reaches the account-wide reauth
    verdict (Option B); because it is not a ``RuntimeError`` it is not swallowed by
    a broad ``except RuntimeError`` (e.g. ``api.py``). It carries NO "stale" /
    "re-authenticate" claim: the credentials are presumed valid and the right
    recovery is an ordinary retry/skip, never an account re-authentication.
    """


class _OwnerKeyRederiveRequired(OwnerKeyLookupTransientError):
    """Internal signal that a locally structurally-defective owner key should
    trigger a single-shot ``force_refresh`` re-derive.

    A LOCAL owner-key STRUCTURE defect (the stored owner key is missing/invalid,
    malformed, or the wrong length) is re-derivable from the (valid) shared key,
    so the caller should re-derive once via ``async_get_owner_key(force_refresh=
    True)`` BEFORE deciding anything -- never escalate the first defect straight
    to reauth. Subclasses the transient base ``OwnerKeyLookupTransientError``
    deliberately: should this internal signal ever leak past the caller's
    orchestration, it fails safe as a benign transient miss (skipped by the
    poll/locate paths, never caught by ``except DecryptionError``, never reaching
    the account-wide reauth verdict). It is NOT a ``DecryptionError`` and makes no
    "re-authenticate" claim.
    """


# Single-shot WARNING dedup for the R4 "persistent structure defect after a
# successful re-derive" notice. Keyed on the entry-scope identity (here ``id(
# cache)`` -- the closest available per-entry handle in this function; this keys
# per cache OBJECT, so the dedup only suppresses cross-poll spam, not distinct
# entries). The R4 contract asserts exactly one WARNING per key.
_warned_rederive_persistent_defect: set[int] = set()


def _classify_owner_key_failure(exc: Exception, *, context: str) -> Exception:
    """Map a low-level owner-key lookup failure to a specific error class.

    ``async_get_owner_key`` collapses distinct root causes into either an
    ``InvalidTag`` (wrong/stale shared key) or a ``RuntimeError`` (missing/empty
    shared key, a partial server-field response, or a generic failure). This helper
    restores the discriminator as a typed class so the failure class name appears
    in logs and the coordinator can pick the correct recovery path. The caller
    preserves the original error via ``raise ... from exc``.

    Deterministic, field-specific matching (first match wins):
      (auth) a non-retryable structured ``error_kind`` (badauthentication /
          auth_error / invalid_grant) -> ``OwnerKeyInvalidError`` (reauth-worthy
          ``DecryptionError``). This is the ONLY reauth-worthy branch and is keyed
          on the structured ``error_kind`` attribute, NEVER on message substrings,
          so a transient text that merely contains "401" (e.g. "retry after 4012
          ms") stays transient. See AP3.
      (a) ``InvalidTag`` -> ``SharedKeyMismatchError`` (genuine credential defect).
      (b) the shared key is genuinely absent/empty -> ``SharedKeyMissingError``
          (genuine credential defect). Recognised primarily by the TYPED
          ``SharedKeyUnavailableError`` raised at the retrieval source (robust to
          message wording, e.g. the non-interactive "shared key not available"
          case), and as a fallback by the legacy local "shared key ... missing or
          empty" message of the defensive empty-return guard in
          ``get_owner_key``.
      (b2) a local owner-key STRUCTURE defect (the stored owner key is missing,
          malformed, or the wrong length) -> ``_OwnerKeyRederiveRequired`` (an
          INTERNAL re-derive signal, NOT reauth). The defect is re-derivable from
          the (valid) shared key, so the caller force-refreshes the owner key once
          before deciding anything. Fail-safe transient subclass; never reauth.
      (c) a partial server-field response (``encryptedOwnerKeyAndMetadata`` /
          ``encryptedOwnerKey`` / "Decrypted owner_key is empty") ->
          ``OwnerKeyLookupTransientError`` (transient server condition).
      (d) everything else (default, inverted) -> ``OwnerKeyLookupTransientError``
          (no "stale" / "re-authenticate" guess).

    Order / reachability: the (auth) ``error_kind`` check runs first and is the
    only path that yields a reauth-worthy ``OwnerKeyInvalidError``. It is
    reachable via a bare ``RuntimeError`` carrying ``error_kind`` propagated from
    the ADM/owner-key getters; ``error_kind``-tagged errors carry none of the
    (a)-(c) wordings, so placing it first does not steal those branches.
    ``InvalidAasTokenError`` does NOT reach this branch (the lower layers
    pre-convert it). The (b2) anchor is distinct from the (c) server-field tokens,
    so a deterministic local structure defect is routed to the re-derive signal
    before the transient fallthrough can hide it.

    Scope of (b2): it covers only STRUCTURAL defects of an owner key that was
    already obtained (missing/invalid value after retrieval, malformed encoding,
    wrong length). Precondition failures raised BEFORE retrieval -- e.g.
    ``get_owner_key.py``'s "Username is not configured" -- deliberately stay on the
    transient default (d): an unset username can be a cold-start race (the username
    cache is not populated yet), and escalating it to reauth would reintroduce the
    cry-wolf prompt this classifier exists to avoid. They are NOT structural
    owner-key defects, so they are intentionally not folded into (b2).
    """
    if is_non_retryable_auth_kind(exc):
        return OwnerKeyInvalidError(
            f"Owner key lookup hit a non-retryable auth failure during {context} "
            "(structured error_kind). The stored credentials are rejected; "
            "re-authentication is required."
        )
    if isinstance(exc, InvalidTag):
        return SharedKeyMismatchError(
            f"Owner key decryption failed (InvalidTag) during {context}: the shared "
            "key is stale or incompatible with this account. A fresh secrets.json "
            "is required (re-authentication)."
        )
    text = str(exc).lower()
    if isinstance(exc, SharedKeyUnavailableError) or (
        "shared key" in text and "missing or empty" in text
    ):
        return SharedKeyMissingError(
            f"Shared key is missing or empty during {context} (incomplete bundle). "
            "Re-import a complete secrets.json."
        )
    if (
        "owner key is missing or invalid" in text
        or "invalid owner_key format" in text
        or "owner key must be exactly" in text
    ):
        return _OwnerKeyRederiveRequired(
            f"The locally stored owner key is structurally defective during "
            f"{context} (missing, malformed, or wrong length). It is re-derivable "
            "from the shared key; a single-shot owner-key re-derive (force_refresh) "
            "is required. This is transient, not a credential rejection."
        )
    if (
        "encryptedownerkeyandmetadata" in text
        or "encryptedownerkey" in text
        or "decrypted owner_key is empty" in text
    ):
        return OwnerKeyLookupTransientError(
            "Owner key retrieval did not complete (transient): the server response "
            "was incomplete. The crypto keys are presumed valid; this will be "
            "retried."
        )
    return OwnerKeyLookupTransientError(
        "Owner key retrieval did not complete (transient): the lookup failed for "
        "an unclassified reason. The crypto keys are presumed valid; this will be "
        "retried."
    )


async def _unwrap_encrypted_identity_key(
    identity_key: bytes, *, cache: TokenCache, device_id: str | None = None
) -> bytes | None:
    """Unwrap a 60-byte encrypted identity key into a 32-byte EIK if possible."""

    if len(identity_key) != EIK_GCM_TOTAL_LEN:
        return None

    try:
        owner_key_info = await async_get_owner_key(cache=cache)
    except Exception as exc:  # pragma: no cover - defensive diagnostic path
        _LOGGER.debug("[DECRYPT] Owner key lookup failed while unwrapping EIK: %s", exc)
        return None

    try:
        decrypted_eik = await asyncio.to_thread(
            decrypt_eik, owner_key_info.key, identity_key
        )
    except Exception as exc:  # pragma: no cover - defensive diagnostic path
        _LOGGER.debug("[DECRYPT] EIK unwrap failed in thread: %s", exc)
        # Try AAD envelope fallback before giving up
        aad_result = _try_unwrap_aesgcm_envelope(
            identity_key, owner_key_info.key, device_id
        )
        if aad_result is not None and len(aad_result) == _EIK_LEN:
            _LOGGER.debug(
                "[DECRYPT] Successfully unwrapped 60-byte EIK via AAD envelope (early path)."
            )
            return bytes(aad_result)
        return None

    if len(decrypted_eik) != _EIK_LEN:
        _LOGGER.debug(
            "[DECRYPT] Unwrapped EIK length %s does not match expected %s bytes",
            len(decrypted_eik),
            _EIK_LEN,
        )
        return None

    _LOGGER.debug(
        "[DECRYPT] Successfully unwrapped 60-byte EIK to 32 bytes (early path)."
    )
    return bytes(decrypted_eik)


# Rotation entries a registration may list for its chain to be followed.
# Real registrations carry one entry per tracker; the bound is the one
# ``_WIRE_SHAPE_MAX_ENTRIES`` uses. Following the chain tries every open
# entry under every key found in the round before, so the work grows with
# the square of the entry count. A longer list is skipped, not cut: a chain
# cut short could name an older key as the newest one, and that key would
# then lead the identity key candidates.
_MAX_ROTATED_EIKS = 32


def _rotated_key_entries(device_registration: Any) -> list[tuple[int, bytes]]:
    """Return ``(creationDate seconds, encryptedEIK)`` of each rotation entry.

    The entries come from ``keyRotationInformation`` (field 29 of
    ``DeviceRegistration``, bytes holding a ``KeyRotationInformation``
    message); field names come from a reverse-engineered schema
    (``docs/FMDN.md``, S6.4). In the order the registration lists them;
    entries without an encrypted key are left out, and a missing
    ``creationDate`` reads as 0. Empty when the field is absent, empty or
    does not parse; nothing is guessed from a blob of another form.
    """
    blob = getattr(device_registration, "keyRotationInformation", None)
    if not isinstance(blob, (bytes, bytearray)) or not blob:
        return []
    message = _get_device_update_pb2().DeviceRegistration.KeyRotationInformation()
    try:
        message.ParseFromString(bytes(blob))
    except Exception:  # noqa: BLE001 - a blob of another form is no key
        return []
    return [
        (
            entry.creationDate.seconds if entry.HasField("creationDate") else 0,
            bytes(entry.encryptedEIK),
        )
        for entry in message.rotatedEIKs
        if entry.encryptedEIK
    ]


def _decrypt_rotated_identity_key(
    previous_key: bytes, encrypted: bytes
) -> bytes | None:
    """Open one rotated key under SHA-256 of ``previous_key``, or ``None``.

    Only the AES-GCM form is accepted (12-byte IV, 32-byte key, 16-byte tag:
    60 bytes). ``decrypt_eik`` would also take a 48-byte blob as unauthenticated
    AES-CBC, which "decrypts" under any key and would hand back noise as a key.
    The 60-byte form leaves exactly 32 bytes of plaintext, so whatever opens
    has the length of an identity key.

    The entry is tried as delivered, then bitwise inverted (``flip_bits``),
    as the key from pairing is in ``async_retrieve_identity_key``: MCU
    trackers store that key inverted. Whether a tracker also stores rotation
    entries inverted is not observed. Trying it is safe, because AES-GCM
    authenticates: an inversion that does not belong opens nothing.
    """
    if len(encrypted) != EIK_GCM_TOTAL_LEN:
        return None
    wrapping_key = hashlib.sha256(previous_key).digest()
    for do_flip in (False, True):
        try:
            return bytes(decrypt_aes_gcm(wrapping_key, flip_bits(encrypted, do_flip)))
        except (InvalidTag, ValueError):
            continue
    return None


def rotated_identity_keys(
    device_registration: Any, paired_keys: Sequence[bytes]
) -> dict[bytes, bytes]:
    """Decrypt a tracker's rotated identity keys along their chain.

    Each rotated key is encrypted with AES-GCM like the key from pairing, but
    under SHA-256 of the identity key before it instead of the owner key, so
    every holder of the previous key can follow a rotation; the scheme is the
    one leonboe1/Spot implements (``LocalFindMyDevice.swift``).

    The chain is followed without trusting the listing order or the dates:
    the known keys start as the 32-byte keys of ``paired_keys``, and every
    entry not yet decrypted is tried under SHA-256 of each key that became
    known in the previous round, until a round opens nothing new. An entry
    that opens under no key (another form, another chain, damaged) costs
    only itself; it neither ends the chain nor hides the entries after it.

    Returns each rotated encrypted key that decrypted, mapped to its identity
    key, oldest first: by the number of rotations from a key of
    ``paired_keys``, then by ``creationDate``, then by listing order. A key
    can only be opened by the key before it, so the step count is the one
    order the cryptography proves; the dates only order keys of equal depth,
    and an entry without a date cannot be mistaken for the oldest of a chain.
    No request and no cache; a single DEBUG line, holding only counts, is
    logged when the limit applies. A registration listing more than
    ``_MAX_ROTATED_EIKS`` entries yields no rotated key at all instead of a
    shortened chain, which could name an older key as the newest one.
    """
    raw_entries = _rotated_key_entries(device_registration)
    if len(raw_entries) > _MAX_ROTATED_EIKS:
        _LOGGER.debug(
            "Rotated identity key chain not followed: %d entries exceed the "
            "limit of %d",
            len(raw_entries),
            _MAX_ROTATED_EIKS,
        )
        return {}
    entries = [
        (created, index, encrypted)
        for index, (created, encrypted) in enumerate(raw_entries)
    ]
    found: dict[bytes, tuple[tuple[int, int, int], bytes]] = {}
    known = list(
        dict.fromkeys(bytes(key) for key in paired_keys if len(key) == _EIK_LEN)
    )
    frontier = list(known)
    depth = 0
    while frontier and len(found) < len(entries):
        depth += 1
        opened: list[bytes] = []
        for created, index, encrypted in entries:
            if encrypted in found:
                continue
            for previous in frontier:
                key = _decrypt_rotated_identity_key(previous, encrypted)
                if key is None:
                    continue
                found[encrypted] = ((depth, created, index), key)
                if key not in known:
                    known.append(key)
                    opened.append(key)
                break
        frontier = opened
    return {
        encrypted: key
        for encrypted, (_order, key) in sorted(
            found.items(), key=lambda item: item[1][0]
        )
    }


# The keys the specification derives from the identity key, by the byte it
# appends before hashing, and the registration field each is stored in
# (``docs/FMDN.md``, S1.2).
_DERIVED_KEY_FIELDS: tuple[tuple[int, str], ...] = (
    (0x01, "recoveryKey"),
    (0x02, "ringKey"),
    (0x03, "unwantedTrackingKey"),
)


def stored_derived_keys_contradict(
    device_registration: Any, identity_key: bytes
) -> bool:
    """Whether the registration stores a derived key ``identity_key`` does not yield.

    The registration may carry the recovery, ring and unwanted tracking
    protection keys, each the first 8 bytes of ``SHA-256(EIK || n)``. A field
    that is empty or of another length says nothing either way; only a stored
    value of the derived length that differs is a contradiction.
    """
    for suffix, field_name in _DERIVED_KEY_FIELDS:
        stored = getattr(device_registration, field_name, None)
        if not isinstance(stored, (bytes, bytearray)) or not stored:
            continue
        derived = calculate_truncated_sha256(identity_key, suffix)
        if len(stored) == len(derived) and not hmac.compare_digest(
            bytes(stored), derived
        ):
            return True
    return False


def with_rotated_identity_keys(
    device_registration: Any,
    candidates: Sequence[bytes],
    rotated_keys: Sequence[bytes],
) -> tuple[list[bytes], bool]:
    """Place the rotated keys among the identity key candidates, in a fixed order.

    ``rotated_keys`` come oldest first, as :func:`rotated_identity_keys`
    returns them. The newest one goes in front of the candidates, as Spot
    adopts it, unless the registration's stored derived keys contradict it
    (:func:`stored_derived_keys_contradict`): then the rotated keys follow the
    candidates, unless those derived keys contradict every candidate but not
    an older rotated key (below).

    When the newest rotated key does not lead, the first key the
    registration's derived keys do not contradict goes in front, searched
    among the candidates first and then among the rotated keys, oldest first;
    the others keep their order. Pairing can hand out several 32-byte
    candidates (two key sources, each also bit-flipped for MCU trackers), and
    a 48-byte blob "decrypts" under any key, so the first of them may be
    noise; and the derived keys may belong to a rotated key in the middle of
    the chain. The stored derived keys are what tells them apart; stored, they
    match at most one key. Without stored derived keys the first candidate
    stays in front.

    The order depends only on the registration, never on which report
    decrypted, so a response without a decryptable report (a sound action
    acknowledgement, metadata only) names the same identity key as one with
    a report. The paired key stays a candidate either way.

    Returns the ordered candidates and whether the newest rotated key leads.
    """
    ordered = [bytes(key) for key in candidates]
    # Two entries can seal the same key (same key, another IV); it is one
    # candidate, kept where the chain first proved it.
    added = list(
        dict.fromkeys(bytes(key) for key in rotated_keys if bytes(key) not in ordered)
    )
    if not added:
        return ordered, False
    newest = added[-1]
    if bytes(rotated_keys[-1]) == newest and not stored_derived_keys_contradict(
        device_registration, newest
    ):
        return [newest, *ordered, *added[:-1]], True
    keys = [*ordered, *added]
    for index, key in enumerate(keys):
        if not stored_derived_keys_contradict(device_registration, key):
            keys.insert(0, keys.pop(index))
            break
    return keys, False


def _status_name_safe(code: Any) -> str:
    """Safely get the string representation of an enum, with a robust fallback."""
    try:
        common_pb2 = _get_common_pb2()
        status_name: str = common_pb2.Status.Name(int(code))
        return status_name
    except Exception:
        try:
            return str(int(code))
        except Exception:
            return str(code)


def _owner_key_gap_remedy(
    lookup: VaultOwnerKeyLookup | None, *, vault_key_used: bool
) -> OwnerKeyRemedy:
    """Map the vault outcome of a version gap to its remedy.

    ``vault`` only when the vault did not hold the version at the last vault read
    that was imported (a later login may have failed to read it). ``report``
    when the vault entry opened (``vault_key_used``) but the identity key does
    not decrypt with it: a new login reads the same entry again. Every other
    outcome is ``login``.
    """
    if vault_key_used:
        return "report"
    if lookup is not None and lookup.status == "version_missing":
        return "vault"
    return "login"


async def _force_refresh_owner_key(cache: TokenCache) -> OwnerKeyInfo:
    """Force-refresh the owner key for a version gap, classifying failures."""
    try:
        return await async_get_owner_key(cache=cache, force_refresh=True)
    except SpotError as exc:
        # Typed transport/gRPC failure during the forced refresh: transient,
        # never "stale" (caught before the generic block, Q5 invariant).
        _LOGGER.debug(
            "Owner-key lookup phase=%s hit a transient SpotError: %s",
            "forced refresh",
            type(exc).__name__,
        )
        raise OwnerKeyLookupTransientError(
            "Owner key retrieval did not complete (transient): the SPOT "
            "request failed at the transport/gRPC layer during refresh. The "
            "crypto keys are presumed valid; this will be retried."
        ) from exc
    except (InvalidTag, RuntimeError) as exc:
        _LOGGER.debug("Owner-key lookup phase=%s failed", "forced refresh")
        raise _classify_owner_key_failure(exc, context="forced refresh") from exc


async def async_retrieve_identity_key(
    device_registration: DeviceRegistration,
    *,
    cache: TokenCache,
    device_id: str | None = None,
    tracker_id: str | None = None,
    _retry: bool = True,
) -> list[bytes]:  # noqa: PLR0912, PLR0915
    """Retrieve the device Ephemeral Identity Key (EIK) asynchronously.

    Flow (async-first, HA-friendly):
    - Check cache for previously decrypted EIKs (performance optimization).
    - Try both MCU bit-flip states to derive candidate keys.
    - Obtain owner key + shared key (async).
    - Decrypt each candidate EIK (CPU-bound → offload to thread).
    - On InvalidTag: try AAD envelope unwrap (matches eid_resolver pattern).
    - Cache decrypted EIKs for future requests.
    - Strictly validate length to avoid silent misuse downstream.

    Performance:
    - Decrypted EIKs are cached using a SHA-256 hash of (encrypted_key + owner_key_version + flip_state).
    - Cache hits avoid expensive AES-GCM decryption (90%+ CPU reduction on repeated polls).
    - Cache automatically invalidates when owner_key_version changes.

    Args:
        device_registration: Tracker registration metadata containing the encrypted EIK.
        cache: Entry-scoped TokenCache used for owner key and username resolution.
        device_id: Optional canonical device ID used as AAD for envelope unwrap.
        tracker_id: Canonical ID as the device list spells it; names the tracker
            in the version-gap register. Defaults to ``device_id``.

    Raises:
        StaleOwnerKeyError: if tracker is encrypted with an older owner key.
        DecryptionError: for generic decryption failures.
        SpotApiEmptyResponseError: propagated if EID info trailers-only response indicates auth/session issue.
        RuntimeError: if the TokenCache is missing (multi-account safety guard).
    """
    encrypted_user_secrets = device_registration.encryptedUserSecrets

    raw_encrypted_identity_key = encrypted_user_secrets.encryptedIdentityKey

    if cache is None:
        raise RuntimeError(
            "TokenCache instance is required to retrieve the tracker identity key."
        )

    if tracker_id is None:
        tracker_id = device_id
    owner_key_version = getattr(encrypted_user_secrets, "ownerKeyVersion", 0)
    # Set when the single-shot structural-defect re-derive below already forced a
    # fresh owner key. It makes the later blind-refresh path a no-op so the owner
    # key is force-refreshed at most once per call (R1: exactly one force_refresh).
    did_force_rederive = False
    try:
        owner_key_info: OwnerKeyInfo = await async_get_owner_key(cache=cache)
    except SpotError as exc:
        # Typed transport/gRPC failure: always transient, never "stale". Caught
        # before the generic block so a network/timeout/status error never lands
        # in the speculative reauth path (Q5 invariant).
        _LOGGER.debug(
            "Owner-key lookup phase=%s hit a transient SpotError: %s",
            "initial lookup",
            type(exc).__name__,
        )
        raise OwnerKeyLookupTransientError(
            "Owner key retrieval did not complete (transient): the SPOT request "
            "failed at the transport/gRPC layer. The crypto keys are presumed "
            "valid; this will be retried."
        ) from exc
    except (InvalidTag, RuntimeError) as exc:
        _LOGGER.debug("Owner-key lookup phase=%s failed", "initial lookup")
        classified = _classify_owner_key_failure(exc, context="initial lookup")
        if not isinstance(classified, _OwnerKeyRederiveRequired):
            raise classified from exc
        # single-shot re-derive: a structural owner-key defect is re-derivable from
        # the (valid) shared key. Mirror the force_refresh pattern below; LINEAR,
        # not recursive -> structurally single-shot (the re-derive's own failures
        # are converted here, never re-entered into the re-derive branch).
        _LOGGER.debug(
            "Owner-key structural defect on initial lookup; re-deriving once "
            "(force_refresh)."
        )
        did_force_rederive = True
        try:
            owner_key_info = await async_get_owner_key(cache=cache, force_refresh=True)
            # Re-arm the persistent-defect WARNING guard: a successful re-derive
            # means the structural defect is resolved, so a future recurrence must
            # warn again instead of being suppressed by a lifetime-accumulating
            # guard (re-arm-on-recovery, mirrors the dedup-guard lesson from the
            # earlier device-drop work).
            _warned_rederive_persistent_defect.discard(id(cache))
        except SpotError as exc2:
            _LOGGER.debug(
                "Owner-key re-derive phase=%s hit a transient SpotError: %s",
                "forced re-derive",
                type(exc2).__name__,
            )
            raise OwnerKeyLookupTransientError(
                "Owner key retrieval did not complete (transient): the forced "
                "re-derive failed at the transport/gRPC layer. The crypto keys are "
                "presumed valid; this will be retried."
            ) from exc2
        except (InvalidTag, RuntimeError) as exc2:
            reclassified = _classify_owner_key_failure(exc2, context="forced re-derive")
            if isinstance(reclassified, _OwnerKeyRederiveRequired):
                # R4 default: still structurally defective AFTER a successful-HTTP
                # re-derive -> transient + WARNING-once (no reauth without an
                # InvalidTag shared-key rejection). Dedup keyed on id(cache) (the
                # per-entry handle available here) so polls do not spam the log.
                rederive_warn_key = id(cache)
                if rederive_warn_key not in _warned_rederive_persistent_defect:
                    _warned_rederive_persistent_defect.add(rederive_warn_key)
                    _LOGGER.warning(
                        "Owner key remains structurally defective after a forced "
                        "re-derive; treating as transient (no re-authentication). "
                        "The lookup will be retried on the next poll."
                    )
                raise OwnerKeyLookupTransientError(
                    "Owner key retrieval did not complete (transient): the owner "
                    "key is still structurally defective after a re-derive. The "
                    "crypto keys are presumed valid; this will be retried."
                ) from exc2
            raise reclassified from exc2

    # Owner-key version gap (issue #246): measured after the initial lookup or
    # the structural-defect re-derive, before the vault lookup and the refresh.
    # It is the only source of the mismatch condition; it drives the gap entry,
    # the vault lookup, the refresh claim and the raise site. A success is
    # recorded without it; it only helps to decide whether that success also
    # ends the gaps of other trackers (``key_available``).
    gap_entered = bool(
        owner_key_version
        and owner_key_info.version is not None
        and owner_key_version > owner_key_info.version
    )
    gap_lookup: VaultOwnerKeyLookup | None = None
    vault_key_used = False
    version_gap = False
    spot_owner_key_version = owner_key_info.version
    # --- Proactive Owner Key Version Mismatch Check ---
    # If the tracker requires a newer owner key version than what we have cached,
    # try the vault entry of that version first (no Spot call). Otherwise
    # force-refresh the owner key BEFORE attempting decryption, at most once per
    # poll cycle or every 300 s per account (claim_owner_key_spot_refresh).
    if gap_entered:
        record_owner_key_version_gap(cache, owner_key_version, device_id=tracker_id)
        gap_lookup = await async_get_vault_owner_key(
            cache=cache, version=owner_key_version
        )
        if gap_lookup.status == "found" and gap_lookup.key is not None:
            _LOGGER.info(
                "Owner key version gap: tracker requires V%s, Spot serves V%s; "
                "using the vault entry.",
                owner_key_version,
                owner_key_info.version,
            )
            owner_key_info = OwnerKeyInfo(gap_lookup.key, owner_key_version)
            vault_key_used = True
        elif claim_owner_key_spot_refresh(cache):
            _LOGGER.info(
                "Owner Key Version mismatch detected: Tracker requires V%s, "
                "Cache has V%s. Refreshing...",
                owner_key_version,
                owner_key_info.version,
            )
            owner_key_info = await _force_refresh_owner_key(cache)
            confirm_owner_key_spot_refresh(cache)
            spot_owner_key_version = owner_key_info.version
        elif owner_key_spot_refresh_confirmed(cache):
            # Throttled, but this window's refresh completed: its answer is the
            # positive evidence. Re-read it, because this call may have read the
            # cache before that refresh stored the new owner key.
            _LOGGER.debug(
                "Owner-key refresh for version gap V%s skipped (throttled, "
                "vault status=%s); using this window's refresh.",
                owner_key_version,
                gap_lookup.status,
            )
            try:
                owner_key_info = await async_get_owner_key(cache=cache)
            except (InvalidTag, RuntimeError) as exc:
                # Same policy as the initial lookup: an InvalidTag is the one
                # positive signal of a wrong shared key (L3) and must not be
                # downgraded here. A structural defect stays transient; the
                # claim of the next window re-derives it.
                classified = _classify_owner_key_failure(exc, context="read-back")
                if not isinstance(classified, _OwnerKeyRederiveRequired):
                    raise classified from exc
                raise OwnerKeyLookupTransientError(
                    "Owner key retrieval did not complete (transient): the owner "
                    "key refreshed in this window could not be read back. This "
                    "will be retried."
                ) from exc
            except Exception as exc:  # noqa: BLE001 - no evidence, so transient
                raise OwnerKeyLookupTransientError(
                    "Owner key retrieval did not complete (transient): the owner "
                    "key refreshed in this window could not be read back. This "
                    "will be retried."
                ) from exc
            spot_owner_key_version = owner_key_info.version
        else:
            # Throttled, and this window's refresh failed or is still running:
            # nothing says what Spot serves now, so classifying a gap would rest
            # on the stale cache (classifier discipline: positive evidence only).
            _LOGGER.debug(
                "Owner-key refresh for version gap V%s skipped (throttled, "
                "window's refresh not confirmed, vault status=%s).",
                owner_key_version,
                gap_lookup.status,
            )
            raise OwnerKeyLookupTransientError(
                "Owner key retrieval did not complete (transient): the owner-key "
                "refresh of this window has not completed, so the version gap "
                "cannot be classified yet. This will be retried."
            )
        version_gap = vault_key_used or (
            owner_key_info.version is not None
            and owner_key_info.version < owner_key_version
        )

    # Spot serves the needed version (or a newer one): no version gap any more.
    # An unknown Spot version proves nothing.
    spot_serves_version = not version_gap and owner_key_info.version is not None
    if spot_serves_version:
        end_owner_key_version_gap(cache, owner_key_version, device_id=tracker_id)
    key_available = vault_key_used or spot_serves_version

    # Build key sources list (matches eid_resolver pattern: try owner + shared)
    key_sources: list[tuple[str, bytes]] = [("owner", owner_key_info.key)]
    try:
        _cached_user = await cache.get(username_string)
        shared_key = await async_get_shared_key(
            cache=cache,
            username=_cached_user if isinstance(_cached_user, str) else None,
        )
        if shared_key is not None:
            key_sources.append(("shared", shared_key))
    except Exception:  # noqa: BLE001 - best-effort
        pass

    candidates: list[bytes] = []
    decrypt_errors: list[Exception] = []

    for _key_source, wrapping_key in key_sources:
        for do_flip in (False, True):
            flipped_blob = flip_bits(raw_encrypted_identity_key, do_flip)

            # --- EIK Cache Lookup (Performance Optimization) ---
            eik_cache_key = _get_eik_cache_key(flipped_blob, owner_key_version, do_flip)
            cached_eik = _eik_cache.get(eik_cache_key)
            if cached_eik is not None:
                _eik_cache_stats["hits"] += 1
                _LOGGER.debug(
                    "EIK cache hit (version=%s, flip=%s)",
                    owner_key_version,
                    do_flip,
                )
                if cached_eik not in candidates:
                    candidates.append(cached_eik)
                continue

            _eik_cache_stats["misses"] += 1
            _LOGGER.debug(
                "EIK cache miss (version=%s, flip=%s, source=%s), decrypting...",
                owner_key_version,
                do_flip,
                _key_source,
            )

            try:
                # CPU-heavy → do not block the event loop
                eik_bytes = await asyncio.to_thread(
                    decrypt_eik, wrapping_key, flipped_blob
                )
                if (
                    not isinstance(eik_bytes, (bytes, bytearray))
                    or len(eik_bytes) != _EIK_LEN
                ):
                    raise DecryptionError(
                        f"Ephemeral identity key invalid (expected {_EIK_LEN} bytes)."
                    )

                key_bytes = bytes(eik_bytes)

                # Cache the decrypted EIK for future requests
                _eik_cache[eik_cache_key] = key_bytes
                _LOGGER.debug(
                    "EIK cached (version=%s, flip=%s, cache_size=%d)",
                    owner_key_version,
                    do_flip,
                    len(_eik_cache),
                )

                if key_bytes not in candidates:
                    candidates.append(key_bytes)
            except InvalidTag:
                # Fallback: try AESGCM envelope with AAD (matches eid_resolver)
                envelope_result = _try_unwrap_aesgcm_envelope(
                    flipped_blob, wrapping_key, device_id=device_id
                )
                if envelope_result is not None and len(envelope_result) == _EIK_LEN:
                    key_bytes = bytes(envelope_result)
                    _eik_cache[eik_cache_key] = key_bytes
                    _LOGGER.info(
                        "EIK decrypted via AAD envelope fallback "
                        "(version=%s, flip=%s, source=%s)",
                        owner_key_version,
                        do_flip,
                        _key_source,
                    )
                    if key_bytes not in candidates:
                        candidates.append(key_bytes)
                    continue
                decrypt_errors.append(InvalidTag())
            except Exception as exc:  # Capture and continue to try other states
                decrypt_errors.append(exc)

    if candidates and vault_key_used:
        # The vault entry opened the EIK: the shared-key source failing to do
        # the same is expected, so skip the metadata call (no Spot call).
        record_owner_key_version_resolved(
            cache,
            owner_key_version,
            device_id=tracker_id,
            key_available=key_available,
        )
        return candidates

    if candidates and not decrypt_errors:
        record_owner_key_version_resolved(
            cache,
            owner_key_version,
            device_id=tracker_id,
            key_available=key_available,
        )
        return candidates

    if gap_entered and version_gap and not candidates:
        record_owner_key_version_gap(
            cache, owner_key_version, device_id=tracker_id, mismatch=vault_key_used
        )
        raise OwnerKeyVersionUnavailableError(
            required_version=owner_key_version,
            current_version=spot_owner_key_version,
            bundle_versions=gap_lookup.versions if gap_lookup is not None else (),
            remedy=_owner_key_gap_remedy(gap_lookup, vault_key_used=vault_key_used),
        ) from (decrypt_errors[-1] if decrypt_errors else None)

    current_owner_key_version = None
    try:
        e2ee_data = await async_get_eid_info(cache=cache)
        current_owner_key_version = (
            e2ee_data.encryptedOwnerKeyAndMetadata.ownerKeyVersion
        )
        _LOGGER.debug(
            "E2EE metadata: current ownerKeyVersion=%s", current_owner_key_version
        )
    except SpotApiEmptyResponseError:
        _LOGGER.error(
            "Failed to decrypt identity key due to empty trailers-only EID info response "
            "(authentication/session). Please re-authenticate and retry."
        )
        raise
    except Exception as meta_exc:  # best-effort diagnostics
        # Downgraded to debug: this metadata fetch is a non-actionable,
        # best-effort diagnostic aid. Its failure (e.g. transient network
        # timeout or SSL teardown) is swallowed and the regular decrypt
        # error path continues unaffected, so it must not surface as a
        # user-facing WARNING.
        _LOGGER.debug("Failed to retrieve E2EE metadata for diagnostics: %s", meta_exc)

    # An unset proto3 ownerKeyVersion reads as 0. That is no version and can
    # never be older than Spot's, so only a set version may take the
    # version-mismatch branch below (clear the owner key, raise
    # StaleOwnerKeyError). The blind refresh further down does not depend on it.
    old_ver = proto3_number_or_none(
        getattr(encrypted_user_secrets, "ownerKeyVersion", None)
    )
    last_exc = decrypt_errors[-1] if decrypt_errors else None
    if (
        current_owner_key_version is not None
        and old_ver is not None
        and old_ver < current_owner_key_version
    ):
        if _retry:
            username = None
            cache_key: str | None = None
            try:
                username = await cache.get(username_string)
            except Exception as cache_exc:
                _LOGGER.debug(
                    "Failed to resolve username from cache before clearing owner key: %s",
                    cache_exc,
                )

            if isinstance(username, str) and username:
                cache_key = f"owner_key_{username}"

            _LOGGER.info(
                "Owner key version mismatch (tracker=%s, current=%s); %s and retrying once.",
                old_ver,
                current_owner_key_version,
                "clearing cached owner key"
                if cache_key
                else "retrying with fresh owner key",
            )

            if cache_key:
                try:
                    # TokenCache clears entries when the value is set to None
                    await cache.set(cache_key, None)
                except Exception as cache_exc:
                    _LOGGER.debug("Failed to clear cached owner key: %s", cache_exc)

            return await async_retrieve_identity_key(
                device_registration,
                cache=cache,
                device_id=device_id,
                tracker_id=tracker_id,
                _retry=False,
            )

        _LOGGER.error(
            "Owner key version mismatch: tracker=%s, current=%s. "
            "This typically occurs after resetting E2EE data for this tracker. "
            "Re-pair this single tracker in the Find My Device app; no account "
            "re-authentication and no new secrets.json are required, and other "
            "devices are unaffected.",
            old_ver,
            current_owner_key_version,
        )
        raise StaleOwnerKeyError(
            "Tracker was encrypted with a stale owner key version; re-pair this "
            "single tracker (no account re-authentication or new secrets.json needed)."
        ) from last_exc

    # Blind refresh: version check unavailable but key is clearly wrong.
    # This mirrors the version-mismatch retry above but works when SPOT gRPC
    # fails to provide current_owner_key_version (common in standalone CLI).
    if (
        not candidates
        and current_owner_key_version is None
        and _retry
        and not did_force_rederive
    ):
        _LOGGER.info(
            "EIK decryption failed and SPOT version check unavailable; "
            "attempting blind owner key refresh."
        )
        try:
            username = await cache.get(username_string)
            if isinstance(username, str) and username:
                await cache.set(f"owner_key_{username}", None)
                await cache.set(f"shared_key_{username}", None)
            # Also clear the bare key (written by generic secrets loop).
            # In HA mode this triggers RuntimeError → ConfigEntryAuthFailed
            # → reauth flow, where the user provides a fresh secrets bundle.
            await cache.set("shared_key", None)
        except Exception as cache_exc:  # noqa: BLE001
            _LOGGER.debug("Failed to clear cached keys: %s", cache_exc)
        try:
            return await async_retrieve_identity_key(
                device_registration,
                cache=cache,
                device_id=device_id,
                tracker_id=tracker_id,
                _retry=False,
            )
        except Exception as refresh_exc:  # noqa: BLE001
            _LOGGER.warning("Blind owner key refresh also failed: %s", refresh_exc)

    if candidates:
        record_owner_key_version_resolved(
            cache,
            owner_key_version,
            device_id=tracker_id,
            key_available=key_available,
        )
        return candidates

    _LOGGER.error(
        "Failed to decrypt identity key (owner key version %s vs. current %s). "
        "If you recently reset E2EE data, re-authenticate or recreate keys. "
        "If the issue persists, clear the integration secrets to force a fresh key derivation.",
        old_ver,
        current_owner_key_version,
    )
    raise DecryptionError("Identity key decryption failed.") from last_exc


def retrieve_identity_key(
    device_registration: DeviceRegistration,
    *,
    cache: TokenCache | None = None,
) -> list[bytes]:
    """Legacy synchronous facade removed in favor of the async API."""

    raise RuntimeError(
        "Legacy sync retrieve_identity_key() has been removed. "
        "Use await async_retrieve_identity_key(..., cache=...) instead."
    )


def _parse_epoch_seconds(value: Any, now_s: float) -> float | None:  # noqa: PLR0911
    """Robustly parse a Unix epoch timestamp (float) from various inputs.

    Handles int, float, str, bytes, and protobuf Time objects.
    Sanitizes strings, checks for finiteness, and applies a plausibility window.

    Returns:
        The timestamp as a float, or None if invalid or implausible.
    """
    v: float
    # bool is an int subclass; reject it explicitly for type parity with the
    # numeric normalizers (normalize_pair_date_value /
    # normalize_creation_timestamp_value), which both guard with
    # ``not isinstance(raw, bool)`` before numeric handling. Without this a
    # bool would fall through to ``float(raw)`` and be treated as a number
    # instead of a type-foreign value (H5 parity).
    if isinstance(value, bool):
        return None
    # Protobuf Timestamp: seconds (+ optional nanos)
    if hasattr(value, "seconds"):
        try:
            secs = float(getattr(value, "seconds"))
            nanos = float(getattr(value, "nanos", 0.0))
            v = secs + nanos / 1e9
        except (TypeError, ValueError):
            return None
    else:
        raw = value
        # Bytes -> UTF-8
        if isinstance(raw, (bytes, bytearray)):
            try:
                raw = raw.decode("utf-8", "strict")
            except Exception:
                return None
        # Sanitize strings (Whitespace, BOM, Non-breaking space)
        if isinstance(raw, str):
            raw = raw.strip().replace("\ufeff", "").replace("\u00a0", "")
        try:
            v = float(raw)
        except (TypeError, ValueError):
            return None

    # Unit heuristic (ms/μs)
    if v > _MICROSECONDS_THRESHOLD:  # microseconds
        v /= 1e6
    elif v > _MILLISECONDS_THRESHOLD:  # milliseconds
        v /= 1e3

    # Finite and plausibility check
    if not math.isfinite(v):
        return None
    # Plausibility: >= 2000-01-01 and <= now + parse window. Reports meet the
    # narrower location bound in _drop_future_reports, after decryption.
    if v < _MIN_VALID_EPOCH_S:
        return None
    if v > (now_s + MAX_PARSED_TIMESTAMP_FUTURE_DRIFT_S):
        return None
    return v


def normalize_pair_date_value(raw: Any, *, now_wall: float) -> int | None:
    """Normalize pairDate values that may include millisecond or microsecond units."""

    if raw is None:
        return None

    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        if not math.isfinite(raw):
            return None

        value = float(raw)
        if value > _MICROSECONDS_THRESHOLD:
            value /= 1e6
        elif value > _MILLISECONDS_THRESHOLD:
            value /= 1e3

        if value < _MIN_VALID_EPOCH_S:
            return None
        if value > (now_wall + MAX_PARSED_TIMESTAMP_FUTURE_DRIFT_S):
            return None
        return int(value)

    ts = _parse_epoch_seconds(raw, now_wall)
    if ts is None:
        return None
    return int(ts)


def normalize_creation_timestamp_value(raw: Any, *, now_wall: float) -> int | None:
    """Normalize encryptedUserSecrets.creationDate inputs."""

    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        if not math.isfinite(raw):
            return None

        value = float(raw)
        if value > _MICROSECONDS_THRESHOLD:
            value /= 1e6
        elif value > _MILLISECONDS_THRESHOLD:
            value /= 1e3

        if value < _MIN_VALID_EPOCH_S:
            return None
        if value > (now_wall + MAX_PARSED_TIMESTAMP_FUTURE_DRIFT_S):
            return None
        return int(value)

    ts = _parse_epoch_seconds(raw, now_wall)
    if ts is None:
        return None
    return int(ts)


async def _offload_decrypt_aes(identity_key: bytes, encrypted_location: bytes) -> bytes:
    """Offload AES-GCM decryption; derive key hash cheaply on event loop."""
    identity_key_hash = hashlib.sha256(identity_key).digest()  # cheap hash → OK on loop
    return await asyncio.to_thread(
        decrypt_aes_gcm, identity_key_hash, encrypted_location
    )


def _promote_identity_key(
    key: bytes,
    candidates: list[bytes],
    *targets: dict[str, Any],
) -> tuple[bytes, list[bytes]]:
    """Move ``key`` to the front of ``candidates`` and record it as the identity key.

    Shared by the own-report and the foreign-report path, so that both promote a
    candidate that authenticated a report in the same way: ``metadata_update`` and
    ``metadata`` carry the promoted key to the cache and the payload instead of the
    stale one, and the remaining reports try it first. Returns the identity key
    bytes and the reordered candidate list for the payload.
    """
    key_bytes = bytes(key)
    for target in targets:
        target["identity_key"] = key_bytes
        target["identityKey"] = key_bytes
    candidates.remove(key)
    candidates.insert(0, key)
    return key_bytes, list(candidates)


def _try_first(key: bytes, candidates: list[bytes]) -> None:
    """Move ``key`` to the front of the order the remaining reports are tried in.

    Unlike :func:`_promote_identity_key` it records nothing: the identity key
    and the candidate list of the payload keep the registration's order, which
    rotated identity keys fix for every response (``docs/FMDN.md`` S6.4).
    """
    candidates.remove(key)
    candidates.insert(0, key)


def _component_keys(
    device_registration: object, identity_keys: Sequence[bytes]
) -> list[tuple[bytes, bytes]]:
    """Return (identity key, per-component key) of a multi-component device.

    Finder reports on a component EID are encrypted to that EID (``docs/FMDN.md``
    S3.4.1). The per-component keys are only tried: they are neither identity keys
    nor candidates, so a success confirms the identity key they came from, and
    only that key may be promoted or persisted.
    """
    if (trackable_components_of(device_registration) or 0) <= 1:
        return []
    return [
        (key, derive_component_key(key, component))
        for key in identity_keys
        if len(key) == EIK_LENGTH
        for component in MEASURED_COMPONENT_ROWS
    ]


async def _offload_decrypt_foreign(
    identity_keys: Sequence[bytes],
    encrypted_location: bytes,
    public_key_random: bytes,
    time_offset: int,
    preferred_reading_id: str | None,
) -> ForeignDecryptResult:
    """Offload ECC-based decryption of a foreign report over all key candidates.

    Every key and every reading of the curve selected from
    ``len(public_key_random)`` is tried in the worker thread; the preferred
    reading goes first. Failures raise the ``ForeignReportError`` family.
    """
    return await asyncio.to_thread(
        decrypt_foreign_report,
        tuple(identity_keys),
        encrypted_location,
        public_key_random,
        time_offset,
        preferred_reading_id=preferred_reading_id,
    )


# ----------------------------- Validation helpers -----------------------------
def _ensure_bytes(value: object) -> bytes | None:
    """Return a ``bytes`` instance when the value can be losslessly coerced."""

    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    return None


def _is_valid_latlon(lat: float, lon: float) -> bool:
    """Validate latitude/longitude are finite and within geographic bounds.

    POPETS'25 notes integer-scaled coordinates (±90/±180 after scaling by 1e7).
    We validate after scaling here and fail fast on out-of-range/NaN/Inf.
    """
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError):
        return False
    if not (math.isfinite(lat_f) and math.isfinite(lon_f)):
        return False
    if not (_LAT_MIN <= lat_f <= _LAT_MAX and _LON_MIN <= lon_f <= _LON_MAX):
        return False
    return True


def _infer_report_hint(status_value: Any) -> str | None:
    """Infer a throttling hint from the protobuf Status.

    Strategy:
    1) Prefer **explicit enum comparisons** (robust across locales).
    2) Fall back to **name substring checks** if enums are unavailable
       in the environment/build (defensive coding for older protobufs).

    Hints:
        - "high_traffic"  → aggregated server-side reports typically throttled more aggressively.
        - "in_all_areas"  → crowdsourced reports available broadly; back off for longer.
        - None            → unknown/irrelevant; coordinator applies no type-specific cooldown.
    """
    # --- Explicit enum mapping (robust path) -----------------------
    common_pb2 = _get_common_pb2()
    try:
        if int(status_value) == getattr(common_pb2.Status, "CROWDSOURCED"):
            return "in_all_areas"
    except Exception:
        pass
    try:
        if int(status_value) == getattr(common_pb2.Status, "AGGREGATED"):
            return "high_traffic"
    except Exception:
        pass

    # --- Conservative fallback based on enum name -------------------
    try:
        name = common_pb2.Status.Name(int(status_value)).lower()
    except Exception:
        return None

    if "high" in name and "traffic" in name:
        return "high_traffic"
    if "in" in name and "all" in name and "areas" in name:
        return "in_all_areas"
    return None


def is_real_location_record(record: dict[str, Any] | None) -> bool:
    """Return True only for an authenticated, decrypted *coordinate* report.

    Clearing the shared decrypt-failure (reauth) budget requires positive proof
    that the account-wide shared key still decrypts. Decrypted coordinates are
    that proof: they are produced exclusively by the authenticated crypto path
    (own/foreign AES-GCM decrypt, then lat/lon validation below). Requiring a real
    coordinate pair is therefore an allowlist for genuine reports and rejects every
    truthy-but-unauthenticated record shape, including:

    - ``metadata_only=True`` sentinel rows -- only secrets-bundle key *material*,
      emitted when no encrypted report decrypts (e.g. a phone without a fresh fix).
    - ``SEMANTIC`` rows -- appended with ``decrypted_location=b""`` and ``continue``d
      before the crypto path, so they carry a server-provided ``semantic_name`` and
      a ``last_seen`` timestamp but ``latitude``/``longitude`` are ``None``.

    Neither shape carries coordinates, so neither may clear the budget; a denylist
    on a single known sentinel (``metadata_only``) would miss the others. ``is not
    None`` (not truthiness) preserves legitimate ``0.0`` coordinates. The metadata
    merges below only ever write key-material/date keys, never ``latitude``/
    ``longitude``, so they cannot make a sentinel/SEMANTIC row look authenticated.
    """
    if not record:
        return False
    return record.get("latitude") is not None and record.get("longitude") is not None


def any_real_location_record(records: list[dict[str, Any]] | None) -> bool:
    """Return True if ANY record in a response authenticates a coordinate report.

    The decrypt proof -- positive evidence that the account-wide shared key still
    decrypts -- is a property of the WHOLE response, not of any single record. A
    display selector that ranks by newest ``last_seen`` (see
    ``api._select_best_location``) can hand back a report-less SEMANTIC/metadata
    row even when a sibling coordinate report decrypted successfully in the same
    response. Evaluating only that collapsed record would discard the proof and
    let a later transient failure trip a spurious reauth. Both automatic paths
    (poll and background push) must therefore run the FULL candidate list through
    this one predicate so a hidden success is never lost. See
    ``is_real_location_record`` for the per-record allowlist.
    """
    if not records:
        return False
    return any(is_real_location_record(record) for record in records)


# ----------------------------- Main decryptor ---------------------------------
def _with_device_name(
    records: list[dict[str, Any]], device_name: str
) -> list[dict[str, Any]]:
    """Give every record the user's device name from the answer, if it has one.

    The coordinator's cache takes it into the name cache, so a device the list
    names with nothing gets this name at the next registry sync.
    """
    if device_name:
        for record in records:
            record["name"] = device_name
    return records


def _drop_future_reports(
    records: list[dict[str, Any]], now_wall: float
) -> list[dict[str, Any]]:
    """Remove records stamped too far ahead, unless that would lose evidence.

    The selectors rank by newest ``last_seen``, so such a record would win and
    the coordinator would then reject it, losing the good report with it.

    All records are kept in two cases. If every record is too far ahead (system
    clock behind), the coordinator rejects and counts the selected one. If only
    records too far ahead carry coordinates, they are the decrypt proof that
    clears the reauth budget (``any_real_location_record``); a plausible place
    name beside them is then still displaced.
    """
    limit = now_wall + MAX_ACCEPTED_LOCATION_FUTURE_DRIFT_S
    plausible = [record for record in records if record["last_seen"] <= limit]
    if not plausible or len(plausible) == len(records):
        return records
    if any_real_location_record(records) and not any_real_location_record(plausible):
        return records
    _LOGGER.debug(
        "Dropping %d location record(s) stamped too far in the future",
        len(records) - len(plausible),
    )
    return plausible


async def async_decrypt_location_response_locations(  # noqa: PLR0912, PLR0915
    device_update_protobuf: DeviceUpdateProto,
    *,
    cache: TokenCache,
    action_feedback: bool = False,
) -> list[dict[str, Any]]:
    """Decrypt and normalize location reports into HA-friendly dicts (async).

    Guarantees:
    - Event loop remains responsive: CPU-heavy crypto is offloaded via asyncio.to_thread().
    - Fail-fast: malformed coordinates are dropped at the decryption boundary,
      preventing bad data from leaking into higher layers (HA Platinum quality).
    - Robust against partial/invalid reports (log and continue).
    - No prints or process termination; errors bubble or are logged with context.

    Raises:
        DecryptionError: if the device has its own encrypted reports and every
            one of them fails authentication (no own-report success). This is an
            account-wide stale-key signal; foreign/crowdsourced failures and
            report-less devices never raise (they return ``[]``/metadata-only).

    Args:
        device_update_protobuf: Raw protobuf payload containing encrypted locations.
        cache: Entry-scoped TokenCache forwarded to key/EID helpers.
        action_feedback: True when the caller recognised the payload as the
            acknowledgement of a Play/Stop Sound (its ``requestUuid`` is one of
            our own Play Sound keys). Such a push carries key material but no
            location report by design, so "No locations found" is expected and
            logged at DEBUG instead of INFO. Decryption itself is unchanged:
            the metadata-only record is still returned.

    POPETS'25 reference (Böttger et al., 2025):
      - Integer-scaled coordinates and validation: §4
      - "High Traffic" vs. "In All Areas" throttling semantics: §4–5
    """
    common_pb2 = _get_common_pb2()
    device_update_pb2 = _get_device_update_pb2()
    # Defensive guards on required metadata
    try:
        device_registration: DeviceRegistration = (
            device_update_protobuf.deviceMetadata.information.deviceRegistration
        )
    except Exception as exc:
        _LOGGER.error("Device registration metadata missing or invalid: %s", exc)
        raise

    raw_device_name = getattr(
        getattr(device_update_protobuf, "deviceMetadata", None),
        "userDefinedDeviceName",
        "",
    )
    device_name = raw_device_name.strip() if isinstance(raw_device_name, str) else ""

    # Extract canonical device ID for AAD envelope unwrap (matches eid_resolver)
    canonic_id = _extract_canonic_id(device_update_protobuf)
    listed_id = _listed_canonic_id(device_update_protobuf) or canonic_id
    # One token per call: a poll and an FCM push each count as one poll for
    # the foreign-reading feedback threshold (three reports in two polls).
    poll_id = object()
    # Per config entry, so two entries never share foreign-reading state; no
    # tracking without a canonical ID. The key is case-normalized (CX-7).
    device_key: DeviceKey | None = (
        foreign_device_key(getattr(cache, "entry_id", None), canonic_id)
        if canonic_id is not None
        else None
    )

    encrypted_user_secrets = device_registration.encryptedUserSecrets
    raw_encrypted_identity_key: bytes = b""
    early_unwrapped_identity_key: bytes | None = None
    try:
        raw_encrypted_identity_key = getattr(
            encrypted_user_secrets, "encryptedIdentityKey", b""
        )
        serialized_length = None
        secrets_blob: bytes | None = None
        try:
            secrets_blob = encrypted_user_secrets.SerializeToString()
            serialized_length = len(secrets_blob)
        except Exception as serialize_exc:  # pragma: no cover - diagnostics only
            _LOGGER.debug(
                "Failed to serialize the encrypted key container for length check: %s",
                serialize_exc,
            )

        if (
            raw_encrypted_identity_key
            and len(raw_encrypted_identity_key) == EIK_GCM_TOTAL_LEN
        ):
            early_unwrapped_identity_key = await _unwrap_encrypted_identity_key(
                raw_encrypted_identity_key, cache=cache, device_id=canonic_id
            )

        # Structure only: field names, types and lengths. Neither the
        # registration message (its text format prints the key escaped) nor
        # the key bytes themselves are logged (AGENTS.md section 5). Guarded:
        # the field walk runs per device on the event loop.
        if _LOGGER.isEnabledFor(logging.DEBUG):
            _LOGGER.debug(
                "[DIAG-SECRETS] Structure Analysis:\n"
                "  - DeviceReg Fields: %s\n"
                "  - Secrets Container Type: %s\n"
                "  - Secrets Serialized Length: %s bytes\n"
                "  - EncryptedIdentityKey Length: %s bytes\n"
                "  - EncryptedIdentityKey Type: %s",
                [field.name for field, _value in device_registration.ListFields()],
                type(encrypted_user_secrets),
                serialized_length if serialized_length is not None else "Unknown",
                len(raw_encrypted_identity_key)
                if raw_encrypted_identity_key
                else "None",
                type(raw_encrypted_identity_key),
            )

        if (
            serialized_length is not None
            and serialized_length > _STRUCTURED_PAYLOAD_LEN_THRESHOLD
        ):
            _LOGGER.warning(
                "[DIAG-ALERT] encryptedUserSecrets serialized length is %d bytes (> %d)."
                " This suggests a wrapped/structured payload instead of a raw key.",
                serialized_length,
                _STRUCTURED_PAYLOAD_LEN_THRESHOLD,
            )

        if (
            early_unwrapped_identity_key is None
            and raw_encrypted_identity_key
            and len(raw_encrypted_identity_key) != _EIK_LEN
        ):
            _LOGGER.debug(
                "[DIAG] Key length is %d (expected %d for raw EIK);"
                " likely GCM-wrapped (normal for Moto Tag / Chipolo).",
                len(raw_encrypted_identity_key),
                _EIK_LEN,
            )

        if (
            early_unwrapped_identity_key is None
            and raw_encrypted_identity_key
            and len(raw_encrypted_identity_key) > _EIK_LEN
        ):
            _LOGGER.debug(
                "[DIAG] Key length %d bytes exceeds expected raw EIK length (%d);"
                " probable GCM-wrapped key (will attempt unwrap).",
                len(raw_encrypted_identity_key),
                _EIK_LEN,
            )

        if secrets_blob is not None and raw_encrypted_identity_key:
            if raw_encrypted_identity_key in secrets_blob:
                offset = secrets_blob.find(raw_encrypted_identity_key)
                prefix_start = max(0, offset - 10)
                prefix_bytes = secrets_blob[prefix_start:offset]
                suffix_start = offset + len(raw_encrypted_identity_key)
                suffix_bytes = secrets_blob[suffix_start : suffix_start + 10]
                # Offset and lengths only; the surrounding bytes are part of
                # the secrets blob and are never logged (AGENTS.md section 5).
                _LOGGER.debug(
                    "[DIAG-SECRETS-BYTE-SCAN] Cloud key located inside encryptedUserSecrets at offset %d."
                    " Prefix (%d bytes) | Suffix (%d bytes)",
                    offset,
                    len(prefix_bytes),
                    len(suffix_bytes),
                )
            else:
                _LOGGER.debug(
                    "[DIAG-SECRETS-BYTE-SCAN] Cloud key NOT found inside encryptedUserSecrets blob."
                    " This suggests the blob holds a distinct container or wrapped value."
                )
    except Exception as exc:  # pragma: no cover - diagnostics only
        _LOGGER.warning(
            "[DIAG-ERROR] Failed to inspect the encrypted key container: %s", exc
        )
        raw_encrypted_identity_key = b""

    raw_encrypted_identity_key = bytes(raw_encrypted_identity_key)
    # An unset proto3 ownerKeyVersion reads as 0, which is no version. Normalize
    # once at the source: the metadata then omits the key, and the report
    # payloads carry None.
    raw_owner_key_version = proto3_number_or_none(
        getattr(encrypted_user_secrets, "ownerKeyVersion", None)
    )

    # Bug 6 fix: Always generate the full candidate set (MCU flip variants,
    # owner + shared keys) so that foreign/crowdsourced FMDN reports can try
    # all identity-key candidates.  Prepend the early-unwrapped key when
    # available — it is the most likely correct key and avoids extra work on
    # the happy path.
    try:
        retrieved_candidates = await async_retrieve_identity_key(
            device_registration,
            cache=cache,
            device_id=canonic_id,
            tracker_id=listed_id,
        )
    except SpotApiEmptyResponseError as exc:
        # This handler is only reachable from the secondary async_get_eid_info()
        # diagnostic call inside async_retrieve_identity_key (line ~511), NOT
        # from the primary owner-key path (which converts to ConfigEntryAuthFailed,
        # caught by the generic except Exception below).
        # Before Bug 6, this call was skipped entirely when early_unwrapped
        # was available, so re-raising unconditionally would regress devices
        # that previously worked fine.  Fall back to the early key when we
        # have one; re-raise only when there is no fallback so the
        # coordinator can trigger ConfigEntryAuthFailed / reauth.
        if early_unwrapped_identity_key is not None:
            _LOGGER.warning(
                "Identity-key retrieval returned SpotApiEmptyResponseError "
                "(%s); falling back to early-unwrapped key.",
                exc,
            )
            retrieved_candidates = []
        else:
            raise
    except Exception as exc:
        if early_unwrapped_identity_key is not None:
            _LOGGER.debug(
                "async_retrieve_identity_key failed (%s), using early-unwrapped key only.",
                exc,
            )
            retrieved_candidates = []
        else:
            raise

    if early_unwrapped_identity_key is not None:
        # The tracker opens without the key of its stated version, so a gap that
        # the lookup above opened for it must not keep the account's status.
        record_owner_key_version_resolved(
            cache, raw_owner_key_version, device_id=listed_id, key_available=False
        )
        early_bytes = bytes(early_unwrapped_identity_key)
        if early_bytes not in retrieved_candidates:
            identity_key_candidates = [early_bytes] + retrieved_candidates
        else:
            identity_key_candidates = retrieved_candidates
    else:
        identity_key_candidates = retrieved_candidates

    # Rotated identity keys join the candidates in an order fixed by the
    # registration alone: the newest one first unless the stored derived keys
    # contradict it, so every response of the device names the same identity
    # key. As candidates they reach the payload, so the Bluetooth matching
    # derives EIDs from them too (docs/FMDN.md, S6.4). The chain runs in a
    # worker thread; a failure there must not cost the paired key's path.
    # Only a registration that lists rotations needs the worker thread.
    # Once rotated keys joined, the order stays the registration's for the
    # whole response: a report that opens under another candidate only moves
    # that candidate up in the order the remaining reports are tried in
    # (``_try_first``), never into ``identity_key``.
    identity_order_fixed = False
    if getattr(device_registration, "keyRotationInformation", None):
        try:
            rotated_keys = list(
                (
                    await asyncio.to_thread(
                        rotated_identity_keys,
                        device_registration,
                        [
                            bytes(key)
                            for key in identity_key_candidates
                            if key is not None
                        ],
                    )
                ).values()
            )
            ordered_candidates, rotated_first = with_rotated_identity_keys(
                device_registration, identity_key_candidates, rotated_keys
            )
        except Exception as exc:  # noqa: BLE001 - best effort, see above
            _LOGGER.debug("Rotated identity keys skipped: %s", type(exc).__name__)
        else:
            added_count = len(ordered_candidates) - len(identity_key_candidates)
            identity_key_candidates = ordered_candidates
            identity_order_fixed = added_count > 0
            if added_count:
                _LOGGER.debug(
                    "Added %d rotated identity key candidate(s) for %s (newest first: %s)",
                    added_count,
                    device_name or canonic_id or "unnamed device",
                    rotated_first,
                )

    identity_key = identity_key_candidates[0] if identity_key_candidates else None
    identity_key_bytes = bytes(identity_key) if identity_key is not None else None
    identity_key_candidate_bytes = [
        bytes(candidate) for candidate in identity_key_candidates
    ]

    # Handle Moto Tag / Chipolo-style 60-byte EIK wrappers by unwrapping to 32 bytes.
    if identity_key_bytes and len(identity_key_bytes) == EIK_GCM_TOTAL_LEN and cache:
        try:
            owner_key_info = await async_get_owner_key(cache=cache)
            decrypted_identity_key = await asyncio.to_thread(
                decrypt_eik, owner_key_info.key, identity_key_bytes
            )
            if len(decrypted_identity_key) == _EIK_LEN:
                _LOGGER.debug("[DECRYPT] Successfully unwrapped 60-byte EIK.")
                identity_key_bytes = bytes(decrypted_identity_key)
                identity_key_candidate_bytes = [identity_key_bytes]
                identity_key = identity_key_bytes
        except Exception as exc:  # pragma: no cover - diagnostics only
            _LOGGER.warning(
                "[DECRYPT] Failed to unwrap 60-byte EIK: %s; retrying with raw key.",
                type(exc).__name__,
            )

    if identity_key is None:
        raise DecryptionError("Identity key derivation returned no candidates.")

    try:
        locations_proto = device_update_protobuf.deviceMetadata.information.locationInformation.reports.recentLocationAndNetworkLocations
    except Exception as exc:
        _LOGGER.error("Location information missing or invalid: %s", exc)
        raise

    is_mcu = is_mcu_tracker(device_registration)

    now_wall = time.time()
    metadata: dict[str, Any] = {}
    metadata_update: dict[str, Any] = {}
    device_registration_metadata: dict[str, Any] = {}
    encrypted_user_secrets_metadata: dict[str, Any] = {}
    device_type_information_metadata: dict[str, Any] = {}

    # ------------------------------------------------------------------
    # PERSISTENCE DATA EXTRACTION (Reboot Bug fix)
    # Preserve pairing and secrets metadata as soon as the protobuf is
    # parsed so the coordinator can persist the refreshed crypto material
    # to the device registry. Without this step, HA restarts lose the
    # decrypted identity key and creation date (Moto Tag / Chipolo lock-on
    # fails).
    # ------------------------------------------------------------------
    if device_registration:
        pair_date_raw = getattr(device_registration, "pairDate", None)
        # An unset proto3 pairDate reads as 0, which is no pairing date.
        if pair_date_raw is not None and not is_unset_number(pair_date_raw):
            metadata_update.setdefault("pair_date", pair_date_raw)
            metadata_update.setdefault("pairDate", pair_date_raw)

        # FIX: Extract manufacturer, model, and fast_pair_model_id for EID resolver
        manufacturer_raw = getattr(device_registration, "manufacturer", None)
        if manufacturer_raw and isinstance(manufacturer_raw, str):
            metadata_update.setdefault("manufacturer", manufacturer_raw)

        model_raw = getattr(device_registration, "model", None)
        if model_raw and isinstance(model_raw, str):
            metadata_update.setdefault("model", model_raw)

        fast_pair_model_id_raw = getattr(device_registration, "fastPairModelId", None)
        if fast_pair_model_id_raw and isinstance(fast_pair_model_id_raw, str):
            metadata_update.setdefault("fast_pair_model_id", fast_pair_model_id_raw)
            metadata_update.setdefault("fastPairModelId", fast_pair_model_id_raw)

    if encrypted_user_secrets:
        creation = getattr(encrypted_user_secrets, "creationDate", None)
        if creation is not None:
            creation_seconds = getattr(creation, "seconds", None)
            # An unset creationDate message reads as seconds == 0.
            if creation_seconds is not None and not is_unset_number(creation_seconds):
                metadata_update.setdefault("secrets_creation_date", creation_seconds)
                metadata_update.setdefault("secretsCreationDate", creation_seconds)
                metadata_update.setdefault("creationDate", creation_seconds)
                metadata_update.setdefault("creation_date", creation_seconds)

    device_type_information = getattr(
        device_update_protobuf, "deviceTypeInformation", None
    )

    pair_date_sources = [
        getattr(device_registration, "pairDate", None),
        getattr(device_update_protobuf, "pairDate", None),
        getattr(device_type_information, "pairDate", None),
    ]

    pair_date: int | None = None
    for candidate in pair_date_sources:
        pair_date = normalize_pair_date_value(candidate, now_wall=now_wall)
        if pair_date is not None:
            break

    if pair_date is not None:
        metadata_update["pair_date"] = pair_date
        metadata_update["pairDate"] = pair_date
        device_registration_metadata["pairDate"] = pair_date
        if device_type_information is not None:
            device_type_information_metadata["pairDate"] = pair_date

    creation_date_sources = [
        getattr(encrypted_user_secrets, "creationDate", None),
        getattr(
            getattr(device_update_protobuf, "encryptedUserSecrets", None),
            "creationDate",
            None,
        ),
        getattr(
            getattr(device_type_information, "encryptedUserSecrets", None),
            "creationDate",
            None,
        ),
    ]

    secrets_creation_date: int | None = None
    for candidate in creation_date_sources:
        secrets_creation_date = normalize_creation_timestamp_value(
            candidate, now_wall=now_wall
        )
        if secrets_creation_date is not None:
            break

    if secrets_creation_date is not None:
        metadata_update["secrets_creation_date"] = secrets_creation_date
        metadata_update["secretsCreationDate"] = secrets_creation_date
        metadata_update["creationDate"] = secrets_creation_date
        metadata_update["creation_date"] = secrets_creation_date
        encrypted_user_secrets_metadata["creationDate"] = secrets_creation_date
        encrypted_user_secrets_metadata["creation_date"] = secrets_creation_date
        if device_type_information is not None:
            device_type_information_metadata["creationDate"] = secrets_creation_date

    if device_registration_metadata:
        metadata["device_registration"] = device_registration_metadata
        metadata.setdefault("deviceRegistration", device_registration_metadata)

    if encrypted_user_secrets_metadata:
        metadata["encrypted_user_secrets"] = encrypted_user_secrets_metadata
        metadata.setdefault("encryptedUserSecrets", encrypted_user_secrets_metadata)

    if device_type_information_metadata:
        metadata["device_type_information"] = device_type_information_metadata
        metadata.setdefault("deviceTypeInformation", device_type_information_metadata)

    # Store identity keys as bytes (coordinator normalizes via _normalize_identity_key)
    if identity_key_bytes is not None and len(identity_key_bytes) == _EIK_LEN:
        metadata_update["identity_key"] = identity_key_bytes
        metadata_update["identityKey"] = identity_key_bytes
    if identity_key_candidate_bytes:
        metadata.setdefault("identity_key_candidates", identity_key_candidate_bytes)
        metadata.setdefault("identityKeyCandidates", identity_key_candidate_bytes)
    if raw_encrypted_identity_key:
        metadata_update.setdefault("encrypted_identity_key", raw_encrypted_identity_key)
        metadata_update.setdefault("encryptedIdentityKey", raw_encrypted_identity_key)
    if raw_owner_key_version is not None:
        metadata.setdefault("owner_key_version", raw_owner_key_version)
        metadata.setdefault("ownerKeyVersion", raw_owner_key_version)

    if metadata_update:
        metadata.update(metadata_update)

    # Assemble reports (preserve semantics; own report is appended if present)
    recent_location = locations_proto.recentLocation
    recent_location_time = locations_proto.recentLocationTimestamp
    network_locations: list[Any] = list(locations_proto.networkLocations)
    network_locations_time: list[Any] = list(locations_proto.networkLocationTimestamps)

    len_diff = len(network_locations) - len(network_locations_time)
    if len_diff > 0:
        network_locations_time.extend([None] * len_diff)
    elif len_diff < 0:
        network_locations_time = network_locations_time[: len(network_locations)]

    if locations_proto.HasField("recentLocation"):
        network_locations.append(recent_location)
        network_locations_time.append(recent_location_time)

    # Optional hard cap (defense-in-depth against pathological inputs)
    if len(network_locations) > _MAX_REPORTS:
        _LOGGER.warning(
            "Truncating reports: %s → %s", len(network_locations), _MAX_REPORTS
        )
        network_locations = network_locations[:_MAX_REPORTS]
        network_locations_time = network_locations_time[:_MAX_REPORTS]

    wrapped: list[WrappedLocation] = []
    _auth_failures = 0  # Track MAC / InvalidTag failures across all reports
    _encrypted_report_count = 0  # Count non-SEMANTIC reports attempted
    # Diff-Review #1: Own-report-only failure tracking. Unlike the mixed
    # counters above (which include foreign/crowdsourced reports that legitimately
    # fail when decrypted with another account's key), these track ONLY the
    # device's own reports (public_key_random == b""). Exhausting every own report
    # is the one account-wide auth signal that warrants reauth escalation.
    _own_encrypted_report_count = 0  # Own (Owner-key) reports attempted
    _own_auth_failures = 0  # Own-report MAC / InvalidTag failures
    _own_report_success = False  # At least one own report authenticated OK
    # P-256 crowdsourced reports that no key and no reading authenticated. Kept
    # apart from _auth_failures: the readings are provisional, so a miss says
    # nothing about the cached EIK and must not invalidate it (Z11).
    _p256_auth_failures = 0
    # The part of them counted in _auth_failures: misses on a device for which
    # a reading has already decrypted a report.
    _p256_counted_failures = 0
    # Foreign reports whose outcome says nothing about the cached EIK: P-256
    # misses, an Sx length without a curve, a malformed payload. They leave the
    # denominator of the invalidation below, so an auth failure beside them
    # still counts as "every key-relevant report failed" (CX-5).
    _key_neutral_report_count = 0

    # FIX #155: Prepare all identity key candidates for multi-candidate retry.
    # async_retrieve_identity_key can return multiple candidates (MCU bit-flip
    # variants, owner+shared key sources). The primary candidate may work for
    # own-reports (AES-GCM) but fail for foreign/crowdsourced reports (ECDH +
    # AES-EAX with different key derivation). Trying all candidates prevents
    # silent loss of all crowdsourced location data.
    all_identity_keys: list[bytes] = [
        bytes(k)
        for k in (identity_key_candidates or [])
        if k is not None and len(k) == _EIK_LEN
    ]
    # Track the active key; promote alternate candidates on success
    active_identity_key: bytes | None = (
        all_identity_keys[0] if all_identity_keys else identity_key
    )

    # Structure for [OWN-REPORT-DIAG], computed once per call on the first
    # own-report failure at DEBUG.
    own_report_structure: tuple[bool, str, str, str | None, str] | None = None

    if len(network_locations) != len(network_locations_time):
        _LOGGER.debug(
            "Mismatched report arrays: locations=%s timestamps=%s (dropping unmatched entries)",
            len(network_locations),
            len(network_locations_time),
        )
    for loc, time_ts in zip_longest(
        network_locations, network_locations_time, fillvalue=None
    ):
        if loc is None or time_ts is None:
            continue
        # Defaults for diagnostic logging in except handlers
        public_key_random = b""
        time_offset = 0
        ts: float | None = None
        own_keys_tried = 0
        try:
            ts = _parse_epoch_seconds(time_ts, now_wall)
            if ts is None:
                _LOGGER.warning(
                    "Dropping one location report due to invalid or missing timestamp (raw=%r).",
                    time_ts,
                )
                continue

            if loc.status == common_pb2.Status.SEMANTIC:
                wrapped.append(
                    WrappedLocation(
                        decrypted_location=b"",
                        time=ts,
                        accuracy=0,  # Internal placeholder, not for display
                        status=loc.status,
                        is_own_report=False,  # SEMANTIC is not an Owner-Report
                        is_network_report=True,  # SEMANTIC hits are network-side, never own AES-GCM
                        name=loc.semanticLocation.locationName,
                    )
                )
                continue

            _encrypted_report_count += 1
            enc = loc.geoLocation.encryptedReport
            encrypted_location: bytes = enc.encryptedLocation
            public_key_random = enc.publicKeyRandom

            if public_key_random == b"":  # Own report
                _own_encrypted_report_count += 1
                if active_identity_key is None:
                    # Unreachable in practice: a None identity_key already raised
                    # DecryptionError at function entry, and active_identity_key
                    # falls back to the non-None identity_key. Kept as a defensive
                    # guard. Intentionally a ValueError (config error, not an auth
                    # signal) so it is NOT counted as an own auth failure and does
                    # not trigger stale-key reauth escalation.
                    raise ValueError(
                        "No identity key available for own-report decryption"
                    )
                # Try every candidate in order, like the foreign path does. Only
                # when all of them fail does the last InvalidTag reach the handler
                # below, so a report still counts as one own auth failure.
                own_keys = all_identity_keys or [active_identity_key]
                last_error: InvalidTag | None = None
                for own_index, own_key in enumerate(own_keys):
                    own_keys_tried += 1
                    try:
                        decrypted_location_raw = await _offload_decrypt_aes(
                            own_key, encrypted_location
                        )
                    except InvalidTag as err:
                        last_error = err
                        continue
                    break
                else:
                    raise last_error or InvalidTag()
                # Authentication passed: the cached identity key still matches the
                # server's own reports. One success proves the key is healthy, so
                # foreign-report failures must not trigger account-wide escalation.
                _own_report_success = True
                if own_key != active_identity_key:
                    # A later candidate authenticated: promote it as the foreign
                    # path does, so the remaining reports try it first and the
                    # payload carries the key that actually decrypted. With
                    # rotated keys the registration fixes the identity key, and
                    # reports sealed with an earlier key are expected.
                    active_identity_key = own_key
                    if identity_order_fixed:
                        _try_first(own_key, all_identity_keys)
                        _LOGGER.debug(
                            "Own report authenticated with identity key candidate "
                            "(index=%d); identity key kept in registration order",
                            own_index,
                        )
                    else:
                        identity_key_bytes, identity_key_candidate_bytes = (
                            _promote_identity_key(
                                own_key, all_identity_keys, metadata_update, metadata
                            )
                        )
                        _LOGGER.info(
                            "Own report authenticated with alternate identity key "
                            "candidate (index=%d)",
                            own_index,
                        )
            else:
                # FIX #155: Foreign/crowdsourced reports use ECDH + AES-EAX
                # with a different key derivation path than own reports.
                # decrypt_foreign_report tries every identity key candidate and
                # every reading of the curve before giving up; failures are
                # classified by type in the handlers below.
                time_offset = 0 if is_mcu else loc.geoLocation.deviceTimeOffset
                foreign_keys = all_identity_keys or (
                    [active_identity_key] if active_identity_key else []
                )
                decrypted_location_raw = None
                # With no candidate at all, decrypt_foreign_report would reject
                # the empty key list as a generic ValueError; skip the attempt
                # and let the payload check below drop the report.
                if foreign_keys:
                    component_keys = _component_keys(device_registration, foreign_keys)
                    foreign_result = await _offload_decrypt_foreign(
                        [*foreign_keys, *(key for _, key in component_keys)],
                        encrypted_location,
                        public_key_random,
                        time_offset,
                        FOREIGN_READING_TRACKER.preferred(device_key)
                        if device_key is not None
                        else None,
                    )
                    decrypted_location_raw = foreign_result.plaintext
                    # An index past the identity keys is a per-component key;
                    # the identity key it was derived from is what counts.
                    candidate_key = (
                        foreign_keys[foreign_result.key_index]
                        if foreign_result.key_index < len(foreign_keys)
                        else component_keys[
                            foreign_result.key_index - len(foreign_keys)
                        ][0]
                    )
                    candidate_index = foreign_keys.index(candidate_key)
                    # Promote successful alternate candidate for remaining reports
                    # and sync identity_key_bytes so payload construction uses
                    # the identity key that actually decrypted, itself or through
                    # a per-component key.
                    if candidate_key != active_identity_key:
                        active_identity_key = candidate_key
                        if identity_order_fixed:
                            _try_first(candidate_key, all_identity_keys)
                            _LOGGER.debug(
                                "Foreign decryption succeeded with identity key "
                                "candidate (index=%d); identity key kept in "
                                "registration order",
                                candidate_index,
                            )
                        else:
                            identity_key_bytes, identity_key_candidate_bytes = (
                                _promote_identity_key(
                                    candidate_key,
                                    all_identity_keys,
                                    metadata_update,
                                    metadata,
                                )
                            )
                            _LOGGER.info(
                                "Foreign decryption succeeded with alternate "
                                "identity key candidate (index=%d)",
                                candidate_index,
                            )
                    if device_key is not None:
                        FOREIGN_READING_TRACKER.note_success(
                            device_key,
                            foreign_result.reading,
                            len(public_key_random),
                        )

            decrypted_location = _ensure_bytes(decrypted_location_raw)
            if decrypted_location is None:
                _LOGGER.warning(
                    "Decrypted location payload is not bytes (type=%s); dropping one report",
                    type(decrypted_location_raw).__name__,
                )
                continue

            wrapped.append(
                WrappedLocation(
                    decrypted_location=decrypted_location,
                    time=ts,
                    accuracy=loc.geoLocation.accuracy,
                    status=loc.status,
                    is_own_report=enc.isOwnReport,
                    # Cryptographic provenance from the decrypt path: an empty
                    # publicKeyRandom is an own AES-GCM report; a non-empty one is a
                    # foreign/crowdsourced ECDH report. This is authoritative even
                    # when the server flags a crowdsourced report as isOwnReport=True.
                    is_network_report=public_key_random != b"",
                    name="",
                )
            )
        except UnsupportedCurveError as unsupported_exc:
            # The Sx length maps to no curve; no key can change that. The
            # tracker WARNING needs a canonical ID; without one: DEBUG only.
            _key_neutral_report_count += 1
            if device_key is not None:
                FOREIGN_READING_TRACKER.note_unsupported(
                    device_key, unsupported_exc.sx_len
                )
            _LOGGER.debug(
                "Skipping one foreign report: %s (time_offset=%s)",
                unsupported_exc,
                time_offset,
            )
        except ForeignReportAuthError as foreign_auth_exc:
            if foreign_auth_exc.curve_name == SECP160R1.name and (
                canonic_id is not None
                and FOREIGN_READING_TRACKER.locked_curve(canonic_id) == SECP256R1.name
            ):
                # The resolver locked this device to a P-256 EID. A 20-byte Sx
                # then comes from a finder that read only part of it
                # (MODERN_P256_X20_TRUNC_*); no key can authenticate such a
                # report, so it says nothing about the cached EIK.
                _key_neutral_report_count += 1
                _LOGGER.debug(
                    "Skipping one secp160r1 foreign report of a device locked "
                    "to a P-256 EID (time_offset=%s): %s",
                    time_offset,
                    foreign_auth_exc,
                )
            elif foreign_auth_exc.curve_name == SECP160R1.name:
                # Same meaning as InvalidTag: the report did not authenticate
                # with the cached key candidates.
                _auth_failures += 1
                _LOGGER.debug(
                    "Decryption auth failed for foreign report "
                    "(time_offset=%s, key_len=%s, candidates=%d): %s",
                    time_offset,
                    len(active_identity_key) if active_identity_key else 0,
                    len(all_identity_keys),
                    foreign_auth_exc,
                )
            else:
                _p256_auth_failures += 1
                if (
                    device_key is not None
                    and FOREIGN_READING_TRACKER.preferred(device_key) is not None
                ):
                    # A reading has decrypted this device before, so a miss
                    # with every key and reading is the stale-key signal a
                    # SECP160R1 failure gives.
                    _auth_failures += 1
                    _p256_counted_failures += 1
                else:
                    # Z11: while no reading has worked for the device, a miss
                    # says nothing about the cached key.
                    _key_neutral_report_count += 1
                if device_key is not None:
                    FOREIGN_READING_TRACKER.note_all_failed(
                        device_key,
                        foreign_auth_exc.curve_name,
                        len(public_key_random),
                        foreign_auth_exc.readings_tried,
                        poll_id,
                    )
                # Per report DEBUG only; the thresholded WARNING comes from
                # the foreign-reading tracker, which needs a canonical ID.
                # Without one this report stays at DEBUG.
                _LOGGER.debug(
                    "No provisional reading authenticated one foreign report "
                    "(time_offset=%s, candidates=%d): %s",
                    time_offset,
                    len(all_identity_keys),
                    foreign_auth_exc,
                )
        except ForeignReportStructureError as structure_exc:
            # Short payload or an Sx that is not on the curve: unusable
            # independently of the key, so it is no authentication signal.
            _key_neutral_report_count += 1
            _LOGGER.debug(
                "Skipping one malformed foreign report: %s (time_offset=%s)",
                structure_exc,
                time_offset,
            )
        except InvalidTag:
            # InvalidTag means AES-GCM authentication failed during decryption.
            _auth_failures += 1
            if public_key_random == b"":  # Own-report auth failure
                _own_auth_failures += 1
            # Per-report detail diagnostics only: a single report failing to
            # authenticate is not actionable on its own (an own report that
            # no longer decrypts for a cause the code does not determine, or a
            # foreign/crowdsourced report keyed to another account, lands
            # here). The user-facing verdict and any reauth decision belong to
            # the stateful, sibling-aware callers (coordinator poll verdict /
            # FCM callback), so this stays DEBUG and
            # carries no reauth advice.
            _LOGGER.debug(
                "Decryption auth failed (InvalidTag) for %s report "
                "(time_offset=%s, key_len=%s, candidates=%d): "
                "report could not be authenticated.",
                "own" if public_key_random == b"" else "foreign",
                time_offset if public_key_random != b"" else "N/A",
                len(active_identity_key) if active_identity_key else 0,
                len(all_identity_keys),
            )
            if public_key_random == b"" and _LOGGER.isEnabledFor(logging.DEBUG):
                # Field numbers, not names: the .proto names of fields 29 and 33
                # come from Spot and are unconfirmed. Fields 29 and 33 and the
                # secrets container show structure only, never a byte; the one
                # value taken from them is field 33 read as a time
                # (f33_as_time). The line also carries the report time, the
                # owner key version, field 14, the number of keys tried and the
                # length of encryptedIdentityKey. Field 29 stays in
                # _SECRET_PROTO_FIELDS of the decoder.
                if own_report_structure is None:
                    own_report_structure = _own_report_structure(device_registration)
                f14, f29, f33, f33_as_time, container_shape = own_report_structure
                _LOGGER.debug(
                    "[OWN-REPORT-DIAG] Own report did not authenticate: "
                    "report_time=%s owner_key_version=%s f14=%s keys_tried=%d "
                    "f29=%s f33=%s f33_as_time=%s (meaning unconfirmed) "
                    "secrets=%s encryptedIdentityKey_len=%d",
                    datetime.datetime.fromtimestamp(ts, tz=datetime.UTC).isoformat()
                    if ts is not None
                    else None,
                    raw_owner_key_version,
                    f14,
                    own_keys_tried,
                    f29,
                    f33,
                    f33_as_time,
                    container_shape,
                    len(raw_encrypted_identity_key),
                )
        except ValueError as ve:
            # Plain ValueError: bad lengths or data outside the foreign-report
            # taxonomy. Authentication failures are typed (InvalidTag above,
            # ForeignReportAuthError above) and never classified by text.
            _LOGGER.warning(
                "Failed to process one location report (malformed data): %s",
                ve,
            )
        except (AttributeError, KeyError, TypeError) as expected_exc:
            # Expected errors from malformed protobuf data - log at warning level
            _LOGGER.warning(
                "Failed to process one location report (malformed data): %s",
                expected_exc,
            )
        except Exception as unexpected_exc:
            # Unexpected errors indicate bugs or API changes - log with stack trace
            _LOGGER.error(
                "Unexpected error processing location report: %s",
                unexpected_exc,
                exc_info=True,
            )

    if _p256_auth_failures:
        _LOGGER.debug(
            "%d crowdsourced P-256 report(s) failed with every provisional "
            "reading; %d of them counted toward identity key cache "
            "invalidation (a reading had decrypted the device before).",
            _p256_auth_failures,
            _p256_counted_failures,
        )

    # FIX: When ALL encrypted reports fail authentication, the cached EIK is
    # likely stale (e.g., after key rotation, re-pairing, or E2EE reset).
    # Invalidate the cache so the next attempt forces a fresh key derivation.
    # Key-neutral foreign reports are left out of the denominator (CX-5).
    if (
        _auth_failures > 0
        and _encrypted_report_count > 0
        and _auth_failures >= _encrypted_report_count - _key_neutral_report_count
        and raw_encrypted_identity_key
    ):
        owner_ver = getattr(encrypted_user_secrets, "ownerKeyVersion", 0)
        removed = invalidate_eik_cache_for_key(raw_encrypted_identity_key, owner_ver)
        # This aggregate notice stays DEBUG and carries no reauth advice: this
        # function is stateless per call (it sees a single poll cycle, often with
        # just one report) and cannot judge whether the failure is persistent. The
        # cache invalidation above is logged once at INFO; the sibling-aware,
        # cross-cycle reauth verdict belongs to the coordinator
        # (PollingOperations) and the FCM callback, which remain the user-facing
        # owners of any WARNING/ERROR. The own-report mismatch is still surfaced
        # via OwnReportIdentityMismatchError below, so the escalation machinery is
        # untouched.
        if removed:
            _LOGGER.debug(
                "All %d key-relevant encrypted location reports failed authentication; "
                "invalidated %d cached identity key(s) to force re-derivation "
                "on the next poll.",
                _auth_failures,
                removed,
            )
        else:
            _LOGGER.debug(
                "All %d key-relevant encrypted location reports failed authentication "
                "but no cached keys were found to invalidate.",
                _auth_failures,
            )

    # Convert to structured payloads for HA entities (with fail-fast validation).
    # Built BEFORE the own-report-mismatch escalation decision below so that
    # decision can use the SAME validated real-coordinate predicate the callers use
    # (`is_real_location_record`), instead of a premature "decrypted to bytes" flag.
    structured: list[dict[str, Any]] = []
    # Decrypted Location messages of this device and response, handed to the
    # schema-drift diagnostic once after the loop (one signature per response).
    parsed_locations: list[Any] = []
    for loc in wrapped:
        try:
            report_hint = _infer_report_hint(loc.status)  # may be None (conservative)

            try:
                setattr(loc, "pair_date", metadata_update.get("pair_date"))
                setattr(
                    loc,
                    "secrets_creation_date",
                    metadata_update.get("secrets_creation_date"),
                )
                setattr(loc, "identity_key", identity_key_bytes)
                _LOGGER.debug("Injected fresh metadata into location object.")
            except Exception as metadata_exc:  # pragma: no cover - diagnostic safety
                _LOGGER.debug("Failed to inject metadata: %s", metadata_exc)

            if loc.status == common_pb2.Status.SEMANTIC:
                payload: dict[str, Any] = {
                    "latitude": None,
                    "longitude": None,
                    "altitude": None,
                    "accuracy": None,  # No coordinates means no meaningful accuracy
                    "last_seen": loc.time,
                    "status": _status_name_safe(loc.status),
                    "status_code": int(loc.status),
                    "is_own_report": False,
                    "is_network_report": loc.is_network_report,
                    "semantic_name": loc.name,
                    "encrypted_identity_key": raw_encrypted_identity_key,
                    "owner_key_version": raw_owner_key_version,
                    "identity_key": identity_key_bytes,
                    "identity_key_candidates": identity_key_candidate_bytes
                    if identity_key_candidate_bytes
                    else None,
                }
                # Internal hint helps the coordinator schedule throttling-aware cooldowns.
                if report_hint:
                    payload["_report_hint"] = report_hint
            else:
                proto_loc = device_update_pb2.Location()
                try:
                    # Protobuf parsing is relatively cheap → inline
                    proto_loc.ParseFromString(loc.decrypted_location)
                except DecodeError as de:
                    _LOGGER.warning(
                        "Failed to parse Location protobuf; dropping one report: %s", de
                    )
                    continue
                parsed_locations.append(proto_loc)

                # --- Fail-fast coordinate validation (POPETS'25 §4) -----------------
                # The protocol uses integer-scaled lat/lon (1e7). We validate *after* scaling.
                latitude = proto_loc.latitude / 1e7
                longitude = proto_loc.longitude / 1e7
                if not _is_valid_latlon(latitude, longitude):
                    # Keep the message non-sensitive: do not print raw coordinates.
                    _LOGGER.warning(
                        "Dropping invalid/out-of-bounds coordinates from one report"
                    )
                    continue
                # ---------------------------------------------------------------------

                altitude = proto_loc.altitude

                if _LOGGER.isEnabledFor(logging.DEBUG):
                    _LOGGER.debug(
                        "Parsed valid coordinates (altitude present: %s)",
                        altitude is not None,
                    )

                status_name = _status_name_safe(loc.status)
                payload = {
                    "latitude": latitude,
                    "longitude": longitude,
                    "altitude": altitude,
                    "accuracy": loc.accuracy,
                    "last_seen": loc.time,
                    "status": status_name,
                    "status_code": int(loc.status),
                    "is_own_report": loc.is_own_report,
                    "is_network_report": loc.is_network_report,
                    "semantic_name": None,
                    "encrypted_identity_key": raw_encrypted_identity_key,
                    "owner_key_version": raw_owner_key_version,
                    "identity_key": identity_key_bytes,
                    "identity_key_candidates": identity_key_candidate_bytes,
                }
                if report_hint:
                    payload["_report_hint"] = report_hint

            # [FIX: UNIVERSAL METADATA MERGE]
            # Apply this to ALL payloads, not just semantic ones.
            # This fixes the "Anchor=None" bug for standard GPS updates.
            if metadata_update:
                if (
                    "secretsCreationDate" in metadata_update
                    and "secrets_creation_date" not in metadata_update
                ):
                    metadata_update["secrets_creation_date"] = metadata_update[
                        "secretsCreationDate"
                    ]
                payload.update(metadata_update)

            # Safety net: ensure identity key propagates even if metadata lacks it
            if "identity_key" not in payload and identity_key_bytes:
                payload["identity_key"] = identity_key_bytes

            if metadata:
                payload.update(metadata)

            # Log with timezone-awareness if HA util is available (debug only)
            if _LOGGER.isEnabledFor(logging.DEBUG):
                try:
                    dt_util = import_module("homeassistant.util.dt")

                    ts_local = dt_util.as_local(
                        datetime.datetime.fromtimestamp(loc.time, tz=datetime.UTC)
                    )
                    _LOGGER.debug(
                        "Time (local): %s | Status: %s | Own: %s",
                        ts_local,
                        loc.status,
                        loc.is_own_report,
                    )
                except Exception:
                    _LOGGER.debug(
                        "Time (epoch): %s | Status: %s | Own: %s",
                        loc.time,
                        loc.status,
                        loc.is_own_report,
                    )

            structured.append(payload)
        except Exception as one_exc:
            _LOGGER.debug(
                "Failed to convert one WrappedLocation to structured payload: %s",
                one_exc,
            )

    if parsed_locations:
        log_unknown_fields(
            "location",
            _first_canonic_id(getattr(device_update_protobuf, "deviceMetadata", None)),
            getattr(
                getattr(device_update_protobuf, "deviceMetadata", None),
                "userDefinedDeviceName",
                "",
            ),
            parsed_locations,
        )

    # Diff-Review #1 / Codex (PR #1153): the device HAS its own encrypted reports
    # and EVERY one failed authentication (no own-report success): none of this
    # device's own reports authenticated with the keys tried here; the cause is
    # not measured -- distinct from
    # foreign/crowdsourced failures (which legitimately fail with other accounts'
    # keys and must NOT escalate). Raise the dedicated OwnReportIdentityMismatchError
    # so the escalation machinery (coordinator poll/locate handlers and the FCM push
    # handler, all gated by per-cycle counting + cooldown) surfaces a reauth repair
    # instead of silently returning empty every cycle -- UNLESS this device already
    # produced a usable foreign/crowdsourced (network) coordinate in this very call.
    # That judgement is made HERE, on the VALIDATED `structured` output, using the
    # exact `is_real_location_record` predicate the callers use to clear the reauth
    # budget: a foreign report that merely decrypted to bytes but then failed
    # protobuf parsing / lat-lon validation (or a SEMANTIC network hit with no
    # coordinate) is NOT a usable fix and must not suppress the escalation. The
    # cache invalidation above still forces own-key re-derivation on the next
    # poll; when a real network fix exists, suppressing the raise lets that
    # good position flow through the normal return path below. (A sibling device
    # decrypting, in the same cycle or at its latest automatic request, is handled
    # one layer up, in the sibling-gated coordinator/FCM callers.)
    if (
        _own_encrypted_report_count > 0
        and _own_auth_failures >= _own_encrypted_report_count
        and not _own_report_success
    ):
        # Detect the network fix by CRYPTOGRAPHIC PROVENANCE (decrypted via the
        # foreign/ECDH path), NOT by the server-supplied ``is_own_report`` flag. This
        # integration's own crowdsourced uploader stamps valid network reports with
        # ``isOwnReport=True`` while carrying a non-empty publicKeyRandom
        # (fmdn_finder/location_uploader.py), so keying off ``not is_own_report``
        # would misclassify such a real fix as an own report, fire the raise, and
        # discard the good coordinate. ``is_network_report`` is set from the actual
        # decrypt branch and is immune to that flag.
        has_network_fix = any(
            record.get("is_network_report") and is_real_location_record(record)
            for record in structured
        )
        if not has_network_fix:
            raise OwnReportIdentityMismatchError(
                "All own-report decryptions failed: none of this device's own "
                "reports could be decrypted with the available identity key "
                "candidates. The cause was not determined; enable debug logging "
                "for this integration to see the [OWN-REPORT-DIAG] line for each "
                "failed report. See the README, Troubleshooting: "
                "'Own location reports fail to decrypt'."
            )

    if not wrapped:
        if action_feedback:
            # Expected for a Play/Stop Sound acknowledgement; at INFO it read
            # like a failed locate after every ring and every stop.
            _LOGGER.debug(
                "[DecryptLocations] Play/Stop Sound acknowledgement push: no "
                "location reports expected."
            )
            _LOGGER.debug("[DecryptLocations] No locations found.")
        else:
            _LOGGER.info("[DecryptLocations] No locations found.")
        # FIX: Merge metadata_update into the returned payload even when no locations.
        # This ensures encrypted_identity_key, secrets_creation_date, owner_key_version,
        # identity_key, etc. are returned for devices (like phones) that have these
        # fields but no location reports yet.
        if metadata or metadata_update:
            metadata_only: dict[str, Any] = {}
            if metadata:
                metadata_only.update(metadata)
            if metadata_update:
                metadata_only.update(metadata_update)
            metadata_only["metadata_only"] = True
            return _with_device_name([metadata_only], device_name)
        return []

    return _with_device_name(_drop_future_reports(structured, now_wall), device_name)


def decrypt_location_response_locations(
    device_update_protobuf: DeviceUpdateProto,
    *,
    cache: TokenCache,
) -> list[dict[str, Any]]:
    """Synchronous legacy facade.

    IMPORTANT:
    - MUST NOT be called from inside Home Assistant's running event loop.
    - Prefer: `await async_decrypt_location_response_locations(...)`.

    Implementation:
    - Runs the async implementation via `asyncio.run` only if no loop is running
      in this thread. Otherwise, raises a clear RuntimeError.
    """
    try:
        asyncio.get_running_loop()  # raises RuntimeError if no loop in this thread
    except RuntimeError:
        # No running loop in this thread → safe to use asyncio.run
        return asyncio.run(
            async_decrypt_location_response_locations(
                device_update_protobuf, cache=cache
            )
        )
    else:
        # A loop is running in this thread → don't deadlock
        raise RuntimeError(
            "Sync decrypt_location_response_locations() used inside a running event loop. "
            "Use `await async_decrypt_location_response_locations(...)` instead."
        )


if __name__ == "__main__":  # Developer self-check only; not used by Home Assistant
    res = parse_device_update_protobuf("")
    try:
        decrypt_location_response_locations(res, cache=cast("TokenCache", None))
    except Exception as exc:
        print(f"Self-check encountered exception (expected outside HA runtime): {exc}")
