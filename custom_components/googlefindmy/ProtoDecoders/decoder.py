# custom_components/googlefindmy/ProtoDecoders/decoder.py
#
#  GoogleFindMyTools - A set of tools to interact with the Google Find My API
#  Copyright © 2024 Leon Böttger. All rights reserved.
#

from __future__ import annotations

import binascii
import datetime
import logging
import math
import os
import subprocess
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from importlib import import_module
from typing import TYPE_CHECKING, Any, Literal, Protocol
from urllib.parse import urlsplit

from google.protobuf.unknown_fields import UnknownFieldSet

from google.protobuf.message import DecodeError, Message

try:
    from zoneinfo import ZoneInfo  # stdlib, Python 3.9+
except ImportError:
    ZoneInfo = None  # type: ignore

if TYPE_CHECKING:
    from custom_components.googlefindmy.Auth.token_cache import TokenCache

from custom_components.googlefindmy.const import PHONE_ID_PREFIX
from custom_components.googlefindmy.NovaApi.nova_request import (
    NovaProtobufDecodeError,
)
from custom_components.googlefindmy.proto3_defaults import proto3_number_or_none
from custom_components.googlefindmy.ProtoDecoders import (
    Common_pb2,
    DeviceUpdate_pb2,
    LocationReportsUpload_pb2,
)
from custom_components.googlefindmy.sound_pair import pair_state
from custom_components.googlefindmy.unknown_field_tree import log_unknown_fields

_LOGGER = logging.getLogger(__name__)

# Process-wide guard so the aggregate canonicless-device WARNING (how many devices
# Google returned without a canonical ID) is announced only once per config entry.
# get_devices_with_location still runs more than once per poll (a capability probe pass
# plus the main poll), but only the main poll passes emit_canonicless_diagnostics=True
# and touches this guard, so the diagnostics are emitted exactly once per poll (CQS). The
# key is the pair (entry scope, count): entry scope (cache.entry_id) keeps two config
# entries
# from silencing each other, and the count re-surfaces the WARNING only when the
# number of affected devices changes (new information). The per-device name is logged
# at DEBUG instead (not guarded), so enabling debug logging always reveals which
# devices are affected.
#
# The guard maps an entry scope (cache.entry_id, or "<no-entry>" in stub mode) to the
# LAST affected-device count that entry warned about. Storing the last count — rather
# than a set of every count ever seen — is the correctness point: a count that returns
# to an earlier value (1 -> 2 -> 1) still re-surfaces, because the comparison is against
# the previous state, not membership in an all-time history that never forgets. A
# recovery (count 0) drops the entry, so a later drop re-warns even if the count returns
# to a pre-recovery value, and the map stays scoped to entries that are actually
# affected. It is cleared per entry on config-entry unload/reload (see
# async_unload_entry) so a reload re-arms the warning for a still-missing device; the
# argument-free reset is the test-isolation hook.
_last_canonicless_count_by_entry: dict[str, int] = {}

# Process-wide map of the device names that were emitted (visible) in the PREVIOUS run of
# get_devices_with_location for each entry scope. It powers the "was visible, now gone"
# transition discriminator: a benign-class device (phone or reduced-listing accessory)
# normally drops silently, but if it was visible last run and disappears now, that is a
# real regression and is treated as warn-worthy. The set is rebuilt from the names
# actually emitted, but only on the main poll (emit_canonicless_diagnostics=True); the
# capability probe pass leaves it untouched so the main poll reads the genuine previous
# poll, not a set the probe already overwrote. A transition therefore warns at most once
# before falling back to silence. It is cleared per entry on the same unload/reset hook
# as the count guard.
_visible_device_names_by_entry: dict[str, set[str]] = {}

# Process-wide, entry-scoped tally of canonicless drops observed on the LAST main
# poll, for the anonymized diagnostics aggregate (P1-2). Unlike the WARNING guard
# above, this is transition-independent: each entry maps to {"total", "benign",
# "warn"} where total == benign + warn and warn counts the tracker-shaped
# (not-benign) drops only, with no "was visible" component. Only the main poll
# (emit_canonicless_diagnostics=True) rewrites it; the capability probe leaves it
# untouched (CQS). The coordinator reads it per poll via get_canonicless_counts.
_canonicless_counts_by_entry: dict[str, dict[str, int]] = {}

# Names of the devices dropped for lack of a canonical id on the LAST main poll,
# per entry scope and regardless of class, each with the number of drops under it
# (two devices can share a name). The stale-device removal reads them: a tracker
# that Google still lists, only without a canonical id, is still in the account and
# must not be removed as missing, and the count tells a new drop from one that was
# already there. Each drop is keyed by ``(name, kind)``, the kind being the class of
# the device Google reports (CANONICLESS_KIND_*), so a phone and a tracker of one
# name that swap roles in one listing do not cancel out. Written and cleared together
# with the tally above; read via get_canonicless_name_counts.
_canonicless_name_counts_by_entry: dict[str, dict[tuple[str, str], int]] = {}

#: Kinds of a canonicless drop, from the device type Google reports for the device
#: (``identifierInformation.type``) and whether it carries an ``information`` block.
CANONICLESS_KIND_ANDROID = "android"
CANONICLESS_KIND_NO_INFORMATION = "no_information"
CANONICLESS_KIND_TRACKER = "tracker"


def get_canonicless_counts(entry_id: str) -> dict[str, int]:
    """Return the last main-poll canonicless drop tally for an entry scope.

    Args:
        entry_id: The entry scope (``cache.entry_id`` or ``"<no-entry>"``).

    Returns:
        A ``{"total", "benign", "warn"}`` dict; all-zero for an entry that has
        not yet recorded a main-poll drop tally.
    """
    counts = _canonicless_counts_by_entry.get(entry_id)
    if counts is None:
        return {"total": 0, "benign": 0, "warn": 0}
    return dict(counts)


def get_canonicless_name_counts(entry_id: str) -> dict[tuple[str, str], int]:
    """Return the names dropped for lack of a canonical id on the last main poll.

    Args:
        entry_id: The entry scope (``cache.entry_id`` or ``"<no-entry>"``).

    Returns:
        Each ``(raw device name, kind)`` with the number of drops under it,
        the kind being one of the ``CANONICLESS_KIND_*`` values; empty for an
        entry without a recorded main poll. A copy, so callers cannot change
        the recorded tally.
    """
    return dict(_canonicless_name_counts_by_entry.get(entry_id, {}))


def _reset_canonicless_warning_state(entry_id: str | None = None) -> None:
    """Clear the canonicless-device warning guard and the visibility-transition map.

    Args:
        entry_id: When ``None`` (test isolation), both module-level maps are cleared
            entirely. When an entry id is given, only that entry's keys are dropped from
            both maps, so unloading or reloading one config entry re-arms its warning on
            the next poll without disturbing other entries' guards. A whole-map clear per
            unload would re-introduce the cross-entry coupling the keyed guard fixed.
    """
    if entry_id is None:
        _last_canonicless_count_by_entry.clear()
        _visible_device_names_by_entry.clear()
        _canonicless_counts_by_entry.clear()
        _canonicless_name_counts_by_entry.clear()
        return
    _last_canonicless_count_by_entry.pop(entry_id, None)
    _visible_device_names_by_entry.pop(entry_id, None)
    _canonicless_counts_by_entry.pop(entry_id, None)
    _canonicless_name_counts_by_entry.pop(entry_id, None)


_text_format_module: Any | None = None


def _get_text_format() -> Any:
    """Lazily import ``google.protobuf.text_format`` outside the event loop."""

    global _text_format_module
    if _text_format_module is None:
        _text_format_module = import_module("google.protobuf.text_format")
    return _text_format_module


def _usable_id_count(entries: Iterable[object] | None) -> int:
    """Count the entries with a non-empty string ``id``, the row loop's entry test.

    Takes the container as the row loop does: iterates it, without asking for its
    truth value or length.
    """
    if entries is None:
        return 0
    count = 0
    for entry in entries:
        value = getattr(entry, "id", None)
        if isinstance(value, str) and value:
            count += 1
    return count


def _android_id_is_zero(value: Any) -> bool:
    """Return whether ``value`` counts as an absent Android ID (proto3 default 0).

    The comparison runs guarded: a value whose ``==`` raises, or whose result has no
    truth value, counts as absent, so one hostile entry yields no phone instead of
    breaking the list.
    """
    try:
        return bool(value == 0)
    except Exception:  # noqa: BLE001 - an unreadable Android ID counts as absent
        return True


def canonicless_android_id(device: Any) -> int | None:
    """Return the Android ID of a phone listed without a canonical ID, else ``None``.

    The one predicate for such a phone: the row in ``get_devices_with_location``
    and the target table in ``api`` both follow it. An entry qualifies when its type
    is ``IDENTIFIER_ANDROID``, it carries no usable canonical ID (neither under
    ``phoneInformation`` nor directly) and its Android ID
    (``phoneInformation.phoneInformationField1``, a proto3 scalar without presence,
    so 0 means absent) is set. The value is personal data: callers keep it in a local
    variable or the target table and never log it.
    """
    try:
        ident = device.identifierInformation
        if ident.type != DeviceUpdate_pb2.IDENTIFIER_ANDROID:
            return None
        phone_info = ident.phoneInformation
        if _usable_id_count(phone_info.canonicIds.canonicId) or _usable_id_count(
            ident.canonicIds.canonicId
        ):
            return None
        android_id = phone_info.phoneInformationField1
    except Exception as err:  # noqa: BLE001 - an unreadable entry is not a phone row
        # Class only: the message of an error raised while reading the entry
        # could carry a field value.
        _LOGGER.debug(
            "Device entry not readable as a phone without canonical ID (%s)",
            type(err).__name__,
        )
        return None
    if isinstance(android_id, bool) or not isinstance(android_id, int):
        return None
    return None if _android_id_is_zero(android_id) else android_id


def supported_action_numbers(device: Any) -> frozenset[int]:
    """Return the action numbers a list entry offers in ``supportedActions``.

    Each element is a serialized ``DeviceMetadata.SupportedActions`` whose ``type``
    sets one field of ``ExecuteActionType``; the field number names the action.
    Observed for one phone without canonical ID (2026-11-14): actions 1, 2, 4, 5, 6, 7, 13 and 14.
    An element that does not parse is skipped.
    """
    numbers: set[int] = set()
    for raw in getattr(device, "supportedActions", ()) or ():
        action = DeviceUpdate_pb2.DeviceMetadata.SupportedActions()
        try:
            action.ParseFromString(bytes(raw))
        except (DecodeError, TypeError, ValueError):
            continue
        if action.HasField("type"):
            numbers.update(field.number for field, _ in action.type.ListFields())
    return frozenset(numbers)


# Field number of ``ExecuteActionType.phoneActionField4``, the phone locate action
# (the request side sets it in ``phone_action_request``).
_PHONE_LOCATE_ACTION = DeviceUpdate_pb2.ExecuteActionType.DESCRIPTOR.fields_by_name[
    "phoneActionField4"
].number


def owned_phone_target(device: Any) -> tuple[str, int] | None:
    """Return ``(canonic_id, android_id)`` of a phone that the locate action can reach.

    The predicate for an Android phone listed with a canonical ID: its type is
    ``IDENTIFIER_ANDROID``, the first entry of ``phoneInformation.canonicIds`` carries
    a non-empty ID (the same entry the row in ``get_devices_with_location`` uses, so
    the returned ID is that row's ``id``), its Android ID
    (``phoneInformation.phoneInformationField1``, 0 means absent) is set and the entry
    offers the phone locate action in ``supportedActions``. A phone without a usable
    first canonical ID is not covered here; ``canonicless_android_id`` handles the
    phone without any canonical ID. The Android ID is personal data: callers keep it
    in a local variable or the target table and never log it.
    """
    try:
        ident = device.identifierInformation
        if ident.type != DeviceUpdate_pb2.IDENTIFIER_ANDROID:
            return None
        phone_info = ident.phoneInformation
        first = phone_info.canonicIds.canonicId[:1]
        canonic_id = getattr(first[0], "id", None) if first else None
        android_id = phone_info.phoneInformationField1
    except Exception as err:  # noqa: BLE001 - an unreadable entry is no locate target
        # Class only: the message of an error raised while reading the entry
        # could carry a field value.
        _LOGGER.debug(
            "Device entry not readable as a phone with canonical ID (%s)",
            type(err).__name__,
        )
        return None
    if not (isinstance(canonic_id, str) and canonic_id):
        return None
    zero = _android_id_is_zero(android_id)
    if isinstance(android_id, bool) or not isinstance(android_id, int) or zero:
        return None
    try:
        offers_locate = _PHONE_LOCATE_ACTION in supported_action_numbers(device)
    except Exception as err:  # noqa: BLE001 - one entry must not break the list
        _LOGGER.debug(
            "Device entry not readable as a phone with canonical ID (%s)",
            type(err).__name__,
        )
        return None
    return (canonic_id, android_id) if offers_locate else None


def _trimmed_or_none(value: str) -> str | None:
    """Return ``value`` without surrounding blanks, or ``None`` if nothing is left.

    Callers pass proto3 ``string`` fields, which read as ``str`` (``""`` when unset),
    so no other type reaches this helper.
    """
    value = value.strip()
    return value or None


def _is_fast_pair_entry(device: Any) -> bool:
    """Return whether a list entry has identifier type 5 (``IDENTIFIER_FASTPAIR``).

    An entry that cannot be read counts as no Fast Pair entry.
    """
    try:
        return bool(
            device.identifierInformation.type == DeviceUpdate_pb2.IDENTIFIER_FASTPAIR
        )
    except Exception:  # noqa: BLE001 - an unreadable entry is no Fast Pair entry
        return False


def fast_pair_information_of(device: Any) -> Any | None:
    """Return the parsed Fast Pair ID block of a list entry, else ``None``.

    Reads ``identifierInformation.fastPairInformation`` (field 5, declared ``bytes``)
    into ``FastPairInformation``, whose ``canonicIds`` hold the canonical ID of a
    Fast Pair entry. An empty or missing block yields ``None``; a block that does not
    parse yields ``None`` too, so the entry falls back to field 3 and the list keeps
    its other rows. Class only in the record: the message of an error raised while
    parsing could carry a field value.
    """
    try:
        raw = device.identifierInformation.fastPairInformation
        if not raw:
            return None
        block = DeviceUpdate_pb2.FastPairInformation()
        block.ParseFromString(bytes(raw))
    except Exception as err:  # noqa: BLE001 - a malformed Fast Pair id block must not break the list
        _LOGGER.debug(
            "Fast Pair ID block of a device entry not readable (%s)",
            type(err).__name__,
        )
        return None
    return block


def fast_pair_record_of(device: Any) -> Any | None:
    """Return the ``DeviceInformation`` inside the Fast Pair record, else ``None``.

    Reads ``DeviceMetadata.fastPairInformation`` (field 10, declared ``bytes``) into
    ``DeviceMetadata.FastPairInformation`` and returns its sub-field 11. The record
    carries key material; callers read only the device type and the model from it,
    never a key (``_list_registration`` is the only key source). A record that does
    not parse yields ``None``. Class only in the record, as above.
    """
    try:
        raw = device.fastPairInformation
        if not raw:
            return None
        record = DeviceUpdate_pb2.DeviceMetadata.FastPairInformation()
        record.ParseFromString(bytes(raw))
    except Exception as err:  # noqa: BLE001 - a malformed Fast Pair record must not break the list
        _LOGGER.debug(
            "Fast Pair record of a device entry not readable (%s)",
            type(err).__name__,
        )
        return None
    return record.information if record.HasField("information") else None


def canonic_id_entries(device: Any) -> Any:
    """Return the canonical ID entries of a list entry, by identifier type.

    Android (type 1): ``phoneInformation.canonicIds``. Fast Pair (type 5): the
    ``canonicIds`` of the Fast Pair ID block (field 5), falling back to field 3 when
    that block holds no usable ID. Every other type: field 3. Callers iterate the
    result and keep their own guard; reading the entry may raise.
    """
    ident = device.identifierInformation
    if ident.type == DeviceUpdate_pb2.IDENTIFIER_ANDROID:
        return ident.phoneInformation.canonicIds.canonicId
    if ident.type == DeviceUpdate_pb2.IDENTIFIER_FASTPAIR:
        block = fast_pair_information_of(device)
        if block is not None and _usable_id_count(block.canonicIds.canonicId):
            return block.canonicIds.canonicId
    return ident.canonicIds.canonicId


def _list_registration(device: Any) -> Any | None:
    """Return the registration of a list entry (``information.deviceRegistration``).

    This is the only source of key material for a row. The Fast Pair record (field 10)
    has the same shape but is not read here.
    """
    if device.HasField("information") and device.information.HasField(
        "deviceRegistration"
    ):
        return device.information.deviceRegistration
    return None  # the Fast Pair record is never a key source


def phone_manufacturer_model(device: Any) -> tuple[str | None, str | None]:
    """Return ``(manufacturer, model)`` from the phone record of a list entry.

    Reads only ``manufacturer`` (field 4) and ``modelNumber`` (field 3) of
    ``DeviceMetadata.phoneInformation``. The record also holds the codename, the
    carrier and the IMEI; none of them leaves this function. A blank value counts as
    missing, and a record that does not parse yields ``(None, None)``, so the row
    keeps its other fields. Class only in the record: the message of an error raised
    while parsing could carry a field value.
    """
    try:
        record = DeviceUpdate_pb2.DeviceMetadata.PhoneInformation()
        record.ParseFromString(bytes(getattr(device, "phoneInformation", b"") or b""))
        manufacturer = _trimmed_or_none(record.manufacturer)
        model = _trimmed_or_none(record.modelNumber)
    except Exception as err:  # noqa: BLE001 - phone metadata must not break the row
        _LOGGER.debug(
            "Phone record of a device entry not readable (%s)", type(err).__name__
        )
        return (None, None)
    return (manufacturer, model)


def _guarded_action_numbers(device: Any) -> frozenset[int]:
    """Return ``supported_action_numbers(device)``, or no action when reading fails.

    A malformed ``supportedActions`` element costs the entry its actions, never the
    row and never the rest of the list. Class only in the record: the message of an
    error raised while reading the entry could carry a field value.
    """
    try:
        return supported_action_numbers(device)
    except Exception as err:  # noqa: BLE001 - supported actions must not break the list
        _LOGGER.debug(
            "Supported actions of a device entry not readable (%s)",
            type(err).__name__,
        )
        return frozenset()


def _apply_sound_fields(row: dict[str, Any], device: Any) -> None:
    """Set the reported actions and the sound readiness of ``row``.

    ``supported_actions`` keeps the action numbers of the entry, sorted, as the
    single source of the sound pair rule (``sound_pair``). Play and Stop are
    ready only together, when one sound pair is complete: half a pair offers
    neither. A malformed ``supportedActions`` element leaves the entry without
    actions (``_guarded_action_numbers``), never without its row.
    """
    actions = _guarded_action_numbers(device)
    row["supported_actions"] = tuple(sorted(actions))
    ready = pair_state(actions) == "complete"
    row["can_ring"] = ready
    row["can_stop_ring"] = ready


def _build_phone_row(
    device: Any, device_name: str, phone_id_for: Callable[[int], str]
) -> dict[str, Any] | None:
    """Return the row of a phone listed without a canonical ID, or ``None``.

    The row id comes from ``phone_id_for`` (a keyed hash, ``phone_identity``); the
    Android ID stays in this frame. A failing or malformed ``phone_id_for`` result
    yields no row, so the entry drops as before.
    """
    android_id = canonicless_android_id(device)
    if android_id is None:
        return None
    try:
        phone_id = phone_id_for(android_id)
    except Exception as err:  # noqa: BLE001 - never let one entry break the list
        _LOGGER.debug(
            "No row id for a phone without canonical ID (%s)", type(err).__name__
        )
        return None
    if not (isinstance(phone_id, str) and phone_id.startswith(PHONE_ID_PREFIX)):
        return None
    row = _build_device_stub(device_name, phone_id)
    row["image_url"] = image_url_of(device)
    row["locate_route"] = "phone"
    row["identifier_type"] = "android"
    row["manufacturer"], row["model"] = phone_manufacturer_model(device)
    _apply_sound_fields(row, device)
    return row


def _identifier_structure(device: object) -> tuple[str, bool, int, int]:
    """Shape of a device's identifier block.

    Returns the enum name of ``identifierInformation.type``, whether
    ``phoneInformation`` is set, and the usable ID count of both branches (phone
    branch, generic branch; the generic count includes the Fast Pair ID block). Type name, presence and counts only, never the IDs,
    so the line can go into a public issue. Never raises an ``Exception``: test
    doubles lack fields, and an enum value newer than the vendored schema has no
    name.
    ``BaseException`` (cancellation, shutdown) propagates.
    """
    try:
        info = getattr(device, "identifierInformation", None)
        type_value = getattr(info, "type", None)
        if isinstance(type_value, int) and not isinstance(type_value, bool):
            try:
                type_name = DeviceUpdate_pb2.IdentifierInformationType.Name(type_value)
            except ValueError:
                type_name = f"UNRECOGNIZED({int.__repr__(type_value)})"
        else:
            type_name = "<absent>"
        phone = getattr(info, "phoneInformation", None)
        # On a real message, reading an unset sub-message returns a default
        # instance, so presence comes from HasField; doubles signal it by the
        # attribute itself.
        has_phone = bool(
            info.HasField("phoneInformation")
            if isinstance(info, Message)
            else phone is not None
        )
        phone_ids = _usable_id_count(
            getattr(getattr(phone, "canonicIds", None), "canonicId", None)
        )
        generic_ids = _usable_id_count(
            getattr(getattr(info, "canonicIds", None), "canonicId", None)
        )
        fast_pair_ids = _usable_id_count(
            getattr(
                getattr(fast_pair_information_of(device), "canonicIds", None),
                "canonicId",
                None,
            )
        )
    except Exception:
        return ("<unreadable>", False, -1, -1)
    return (type_name, has_phone, phone_ids, generic_ids + fast_pair_ids)


class _DecryptLocationsCallable(Protocol):
    """Runtime signature for the decrypt helper imported lazily."""

    def __call__(
        self,
        device_update_protobuf: DeviceUpdate_pb2.DeviceUpdate,
        *,
        cache: TokenCache,
    ) -> list[dict[str, Any]] | None: ...


# --------------------------------------------------------------------------------------
# Pretty printer helpers (dev tooling)
# --------------------------------------------------------------------------------------


# Fields that hold or wrap key material, tracker secrets or personal data of the
# phone or the account. Developer output shows at most their length; the
# integration never logs them. `tests/test_decoder_spot_schema.py` fails on a new
# field whose name reads like a secret or like personal data and that is neither
# listed here nor explained there. Only scalar fields count: `phoneInformation`
# on `IdentitfierInformation` is a message that holds the canonical ids, and a
# message of a listed name shows its fields one by one.
# The phone record (DeviceMetadata.PhoneInformation) holds the IMEI, the first
# registration date and the account e-mail address: never logged, not even truncated.
_SECRET_PROTO_FIELDS: frozenset[str] = frozenset(
    {
        "contactInfo",
        "cookieValue",
        "droidGuardResults",
        # Observed on 2026-11-10, meaning unknown: text, an identifier-like
        # string or a nested blob of unknown content.
        "eidResponseField3",
        "eidResponseField5",
        "email",
        "encryptedEIK",
        "infoMessage",
        "encryptedPrivateKeyWrapper",
        "fastPairInformation",  # withholds both Fast Pair fields by name
        "firstRegistrationDate",
        "imei",
        "inviteeKey",
        "inviterKey",
        "keyRotationInformation",
        "metadataField11",
        "metadataField13",
        # 19-digit decimal (62 bit) on phones; shape matches the GSF Android ID, not confirmed.
        "phoneInformationField1",
        # Fields of the phone record, meaning unknown (observed 2026-11-12, n=1 phone).
        "phoneInformationField10",
        "phoneInformationField20",
        "phoneInformationField21",
        "phoneInformationField23",
        "phoneInformation",
        # Phone record fields seen in the answer to a locate request (observed
        # 2026-11-14 and 2026-11-15, n=1 phone): Wi-Fi network name, SIM name and
        # the encrypted location, with their forms. The two numbers of unknown
        # meaning stay hidden like the other unknown fields of the phone record.
        "wifiInformation",
        "ssid",
        "phoneWifiInformationField2",
        "simInformation",
        "simDisplayName",
        "phoneSimInformationField2",
        "phoneInformationField36",
        "encrypted",
        "ciphertext",
        "iv",
        # The AES key sent with a locate request; it decrypts the answer.
        "phoneLocateField1",
        "phoneNumber",
        "privateKey",
        "recoveryKey",
        "registrationField15",
        "registrationField38",
        "reportsEncryptedWithServerKey",
        "ringKey",
        "sharingKeys",
        "unwantedTrackingKey",
        "updateForAccount",
    }
)


_SECRET_MESSAGE_FIELD = "gcmRegistrationId"  # The FCM push token of this client.


def _clear_secret_fields(message: Message) -> None:
    """Remove the scalar fields of ``_SECRET_PROTO_FIELDS``, also in sub-messages.

    ``gcmRegistrationId`` is removed as a whole: its only field is a plain ``id``.
    """
    for field, value in message.ListFields():
        if field.message_type is None:
            if field.name in _SECRET_PROTO_FIELDS:
                message.ClearField(field.name)
        elif field.name == _SECRET_MESSAGE_FIELD:
            message.ClearField(field.name)
        elif isinstance(value, Message):
            _clear_secret_fields(value)
        else:
            items = value.values() if hasattr(value, "values") else value
            for item in items:
                _clear_secret_fields(item)


def _redacted_copy(message: Message) -> Message:
    """Return a copy of ``message`` without secret fields for developer output."""
    copy = type(message)()
    copy.CopyFrom(message)
    _clear_secret_fields(copy)
    return copy


def custom_message_formatter(
    message: Message,
    indent: str,
    _as_one_line: bool,
) -> str:
    """Format protobuf messages with bytes fields as hex strings (dev convenience).

    Note:
        This is a developer-facing utility and is intentionally tolerant to schema changes.
        Time fields (named 'Time') are rendered as ISO-8601 UTC (Z). Optionally, when the
        environment variable GOOGLEFINDMY_DEV_TZ is set to a valid IANA zone (e.g.,
        "Europe/Berlin"), a second line with that display timezone is printed.
        This output is for human readability only and must not be used for program logic.
    """
    lines = []
    indent = f"{indent}"
    indent = indent.removeprefix("0")

    # Resolve optional display timezone from env; default to UTC.
    display_tz_name = os.environ.get("GOOGLEFINDMY_DEV_TZ", "UTC")
    display_tz: datetime.tzinfo = datetime.UTC
    if display_tz_name == "UTC" or ZoneInfo is None:
        display_tz_name = "UTC"
    else:
        try:
            display_tz = ZoneInfo(display_tz_name)
        except Exception:
            display_tz = datetime.UTC
            display_tz_name = "UTC"

    for field, value in message.ListFields():
        if field.name == _SECRET_MESSAGE_FIELD:
            lines.append(f"{indent}{field.name}: <redacted>")
        elif field.message_type is None and field.name in _SECRET_PROTO_FIELDS:
            size = len(value) if hasattr(value, "__len__") else 1
            lines.append(f"{indent}{field.name}: <redacted len={size}>")
        elif field.type == field.TYPE_BYTES:
            # Repeated bytes fields hold a container of values.
            for item in [value] if isinstance(value, bytes) else value:
                hex_value = binascii.hexlify(item).decode("utf-8")
                lines.append(f'{indent}{field.name}: "{hex_value}"')
        elif field.type == field.TYPE_MESSAGE:
            # The upb descriptor of current runtimes has no `label`, so repeated
            # is read from the value (as in `unknown_field_tree`).
            if not isinstance(value, Message):
                for sub_message in value:
                    if field.message_type.name == "Time":
                        # seconds (+ optional nanos) -> float seconds
                        secs = getattr(sub_message, "seconds", 0)
                        nanos = getattr(sub_message, "nanos", 0)
                        unix_time = float(secs) + float(nanos) / 1e9

                        dt_utc = datetime.datetime.fromtimestamp(
                            unix_time, tz=datetime.UTC
                        )
                        utc_str = dt_utc.isoformat().replace("+00:00", "Z")
                        if display_tz_name == "UTC":
                            lines.append(
                                f"{indent}{field.name} {{\n{indent}  utc: {utc_str}\n{indent}}}"
                            )
                        else:
                            dt_disp = dt_utc.astimezone(display_tz)
                            disp_str = dt_disp.isoformat()
                            lines.append(
                                f"{indent}{field.name} {{\n{indent}  utc: {utc_str}\n{indent}  {display_tz_name}: {disp_str}\n{indent}}}"
                            )
                    else:
                        nested_message = custom_message_formatter(
                            sub_message, f"{indent}  ", _as_one_line
                        )
                        lines.append(
                            f"{indent}{field.name} {{\n{nested_message}\n{indent}}}"
                        )
            elif field.message_type.name == "Time":
                # seconds (+ optional nanos) -> float seconds
                secs = getattr(value, "seconds", 0)
                nanos = getattr(value, "nanos", 0)
                unix_time = float(secs) + float(nanos) / 1e9

                dt_utc = datetime.datetime.fromtimestamp(unix_time, tz=datetime.UTC)
                utc_str = dt_utc.isoformat().replace("+00:00", "Z")
                if display_tz_name == "UTC":
                    lines.append(
                        f"{indent}{field.name} {{\n{indent}  utc: {utc_str}\n{indent}}}"
                    )
                else:
                    dt_disp = dt_utc.astimezone(display_tz)
                    disp_str = dt_disp.isoformat()
                    lines.append(
                        f"{indent}{field.name} {{\n{indent}  utc: {utc_str}\n{indent}  {display_tz_name}: {disp_str}\n{indent}}}"
                    )
            else:
                nested_message = custom_message_formatter(
                    value, f"{indent}  ", _as_one_line
                )
                lines.append(f"{indent}{field.name} {{\n{nested_message}\n{indent}}}")
        else:
            lines.append(f"{indent}{field.name}: {value}")
    return "\n".join(lines)


# --------------------------------------------------------------------------------------
# Protobuf parse helpers (stable API)
# --------------------------------------------------------------------------------------


def parse_location_report_upload_protobuf(
    hex_string: str,
) -> LocationReportsUpload_pb2.LocationReportsUpload:
    """Parse LocationReportsUpload from a hex string.

    Raises:
        NovaProtobufDecodeError: If the response cannot be decoded as a valid Protobuf.
    """
    location_reports = LocationReportsUpload_pb2.LocationReportsUpload()
    try:
        location_reports.ParseFromString(bytes.fromhex(hex_string))
    except (DecodeError, ValueError, binascii.Error) as exc:
        _LOGGER.error(
            "Failed to decode Google Protobuf response (LocationReportsUpload): %s",
            exc,
        )
        raise NovaProtobufDecodeError(
            f"LocationReportsUpload decode failed: {exc}"
        ) from exc
    return location_reports


def parse_device_update_protobuf(
    hex_string: str,
) -> DeviceUpdate_pb2.DeviceUpdate:
    """Parse DeviceUpdate from a hex string.

    Raises:
        NovaProtobufDecodeError: If the response cannot be decoded as a valid Protobuf.
    """
    device_update = DeviceUpdate_pb2.DeviceUpdate()
    try:
        device_update.ParseFromString(bytes.fromhex(hex_string))
    except (DecodeError, ValueError, binascii.Error) as exc:
        _LOGGER.error(
            "Failed to decode Google Protobuf response (DeviceUpdate): %s",
            exc,
        )
        raise NovaProtobufDecodeError(f"DeviceUpdate decode failed: {exc}") from exc
    device = device_update.deviceMetadata
    log_unknown_fields(
        "device_update",
        _first_canonic_id(device),
        device.userDefinedDeviceName,
        [device_update],
    )
    return device_update


def parse_device_list_protobuf(
    hex_string: str,
) -> DeviceUpdate_pb2.DevicesList:
    """Parse DevicesList from a hex string.

    Raises:
        NovaProtobufDecodeError: If the response cannot be decoded as a valid Protobuf.
    """
    device_list = DeviceUpdate_pb2.DevicesList()
    try:
        device_list.ParseFromString(bytes.fromhex(hex_string))
    except (DecodeError, ValueError, binascii.Error) as exc:
        _LOGGER.error(
            "Failed to decode Google Protobuf response (DevicesList): %s",
            exc,
        )
        raise NovaProtobufDecodeError(f"DevicesList decode failed: {exc}") from exc
    for index, device in enumerate(device_list.deviceMetadata):
        # One comparison slot per device; a device without a canonical ID is
        # keyed by its position so that two such devices do not share a slot.
        log_unknown_fields(
            "device_list",
            _first_canonic_id(device) or f"#{index}",
            device.userDefinedDeviceName,
            [device],
        )
    return device_list


def _first_canonic_id(device: object) -> str:
    """First usable canonical ID of a device message, else ``""``.

    Only the comparison slot of `log_unknown_fields` uses it; it is never
    logged. The phone branch is read first, then the Fast Pair ID block, as in
    `canonic_id_entries`. Never
    raises an Exception: call sites evaluate it before the helper's own guard.
    """
    try:
        info = getattr(device, "identifierInformation", None)
        phone = getattr(info, "phoneInformation", None)
        for holder in (phone, fast_pair_information_of(device), info):
            entries = getattr(getattr(holder, "canonicIds", None), "canonicId", None)
            for entry in entries if entries is not None else ():
                value = getattr(entry, "id", None)
                if isinstance(value, str) and value:
                    return value
    except Exception:  # noqa: BLE001 - a foreign object must not break decoding
        return ""
    return ""


# --------------------------------------------------------------------------------------
# Canonical ID extraction
# --------------------------------------------------------------------------------------


def trackable_components_of(registration: object) -> int | None:
    """Return ``DeviceCapabilities.trackableComponents`` of a registration.

    ``capabilities`` is declared ``bytes`` because foreign content must not fail
    the device list (see ``ProtoDecoders/AGENTS.md``). This is the only reader:
    it returns ``None`` for anything but a positive count and logs no content.
    """
    raw = getattr(registration, "capabilities", None)
    if not isinstance(raw, bytes) or not raw:
        return None
    capabilities = DeviceUpdate_pb2.DeviceCapabilities()
    try:
        capabilities.ParseFromString(raw)
    except DecodeError:
        return None
    count = capabilities.trackableComponents
    return count if count > 0 else None


# Inner fields of `LocationInformation.locationInformationField1/2` (observed
# 2026-11-30, n=2 models, 3 rings): #1 = accepted by Google, #3 = executed by
# the tracker. Only these lengths of #3 were measured as executed; every other
# shape stays undecided (`executed=None`). The field comments in
# DeviceUpdate.proto cover a longer span (2026-11-30 to 2026-12-01) that also
# includes a start that did not ring: its push carried field 2 with an inner #2
# of length 4, one sample on one model, which is not enough for a rule.
_SOUND_INNER_ACCEPTED = 1
_SOUND_INNER_EXECUTED = 3
_SOUND_EXECUTED_LENGTH: dict[str, int] = {"start": 3, "stop": 0}
_WIRE_TYPE_LEN = 2


@dataclass(frozen=True, slots=True)
class SoundActionFeedback:
    """What one sound acknowledgement push says about a Play or Stop Sound.

    Attributes:
        phase: ``"start"`` for outer field 1, ``"stop"`` for outer field 2.
            Field 2 also follows a Play Sound that did not ring (inner field
            2, length 4, so ``executed`` is ``None``); callers match the push
            to their own request instead of trusting the phase alone.
        accepted: the inner field 1 is present (accepted by Google).
        executed: ``True`` for the measured shape of inner field 3 (start:
            length 3, stop: length 0), ``False`` without inner field 3, and
            ``None`` for any other shape.
    """

    phase: Literal["start", "stop"]
    accepted: bool
    executed: bool | None


def _inner_shape(fields: UnknownFieldSet) -> str:
    """Numbers, wire types and lengths of the inner fields, never a value."""
    items: list[str] = []
    for field in fields:
        if field.wire_type == _WIRE_TYPE_LEN:
            items.append(f"#{field.field_number}:len={len(field.data)}")
        else:
            items.append(f"#{field.field_number}:wire={field.wire_type}")
    return ", ".join(items)


def sound_action_feedback_of(device_update: object) -> SoundActionFeedback | None:
    """Read the sound acknowledgement of a ``DeviceUpdate`` push, if it has one.

    The outer fields ``locationInformationField1`` (start) and
    ``locationInformationField2`` (stop) are declared ``bytes`` (type rule in
    ``ProtoDecoders/AGENTS.md``); this guarded helper is their only reader. It
    parses the inner bytes into the field-less form
    ``LocationInformationActionStatus`` and reads the unknown fields by number,
    wire type and length. If both outer fields are set, field 2 wins.

    Args:
        device_update: a parsed ``DeviceUpdate`` or any stand-in object.

    Returns:
        The feedback, or ``None`` when no outer field is set, the bytes do not
        parse, or the object is not shaped like a ``DeviceUpdate``.

    Never raises an Exception and never logs payload content: a DEBUG line
    carries only the phase and the numbers, wire types and lengths.
    """
    try:
        metadata = getattr(device_update, "deviceMetadata", None)
        information = getattr(metadata, "information", None)
        location = getattr(information, "locationInformation", None)
        start_raw = getattr(location, "locationInformationField1", None)
        stop_raw = getattr(location, "locationInformationField2", None)
        if isinstance(stop_raw, bytes) and stop_raw:
            phase: Literal["start", "stop"] = "stop"
            raw = stop_raw
            if isinstance(start_raw, bytes) and start_raw:
                _LOGGER.debug(
                    "Sound feedback carries both outer fields; reading field 2"
                )
        elif isinstance(start_raw, bytes) and start_raw:
            phase = "start"
            raw = start_raw
        else:
            return None
        status = DeviceUpdate_pb2.LocationInformationActionStatus()
        try:
            status.ParseFromString(raw)
        except DecodeError:
            _LOGGER.debug(
                "Sound feedback (%s): outer field len=%d does not parse",
                phase,
                len(raw),
            )
            return None
        fields = UnknownFieldSet(status)
        accepted = False
        executed_lengths: list[int] = []
        other = False
        for field in fields:
            number = field.field_number
            is_len = field.wire_type == _WIRE_TYPE_LEN
            if number == _SOUND_INNER_ACCEPTED and is_len:
                accepted = True
            elif number == _SOUND_INNER_EXECUTED and is_len:
                executed_lengths.append(len(field.data))
            else:
                other = True
        executed: bool | None
        if executed_lengths == [_SOUND_EXECUTED_LENGTH[phase]] and not other:
            executed = True
        elif not executed_lengths and not other:
            executed = False
        else:
            executed = None
            _LOGGER.debug(
                "Sound feedback (%s): unmeasured shape %s", phase, _inner_shape(fields)
            )
        return SoundActionFeedback(phase=phase, accepted=accepted, executed=executed)
    except Exception:  # noqa: BLE001 - a foreign object must not break the push path
        return None


# Hosts of Google's device images. Only this one was measured (2026-11-10): https,
# ``200 image/png`` without sign-in, no identifier of the account or the device in
# the address, the same address for every device of one model. A host is added only
# after the same measurement; ``tests/test_device_tracker_entity_picture.py`` pins it.
_IMAGE_HOSTS: frozenset[str] = frozenset({"lh3.googleusercontent.com"})


def is_allowed_image_url(value: object) -> bool:
    """Return True if ``value`` is an ``https`` address on one of ``_IMAGE_HOSTS``.

    The host is compared exactly (no suffix match); an address with userinfo, an
    explicit port, whitespace or control characters is refused.
    """
    if not isinstance(value, str) or not value:
        return False
    if any(ch.isspace() or not ch.isprintable() for ch in value):
        return False
    try:
        parts = urlsplit(value)
        port = parts.port
    except ValueError:
        return False
    if parts.scheme != "https" or port is not None:
        return False
    if parts.username is not None or parts.password is not None:
        return False
    return parts.hostname in _IMAGE_HOSTS


def _image_url_candidates(device: Any) -> Iterable[str]:
    """Yield the image addresses of a device in order of precedence.

    ``imageInformation.imageUrl``, then the ``componentImages`` entries, then the
    ``deviceComponentsInformation`` entries of the registration. The two repeated
    fields are ``bytes`` (see ``ProtoDecoders/AGENTS.md``); an entry that does not
    parse into its form is skipped.
    """
    if device.HasField("imageInformation"):
        image_information = device.imageInformation
        yield image_information.imageUrl
        for raw in image_information.componentImages:
            component = DeviceUpdate_pb2.ImageInformation.ComponentImage()
            try:
                component.ParseFromString(raw)
            except DecodeError:
                continue
            yield component.imageUrl
    if not (
        device.HasField("information")
        and device.information.HasField("deviceRegistration")
        and device.information.deviceRegistration.HasField("deviceTypeInformation")
    ):
        return
    type_information = device.information.deviceRegistration.deviceTypeInformation
    for raw in type_information.deviceComponentsInformation:
        component_information = DeviceUpdate_pb2.DeviceComponentInformation()
        try:
            component_information.ParseFromString(raw)
        except DecodeError:
            continue
        yield component_information.imageUrl


def image_url_of(device: Any) -> str | None:
    """Return the first allowed image address of a ``DeviceMetadata``, else None.

    The address is returned unchanged (no size suffix added or removed). Nothing
    here logs the address.
    """
    try:
        for candidate in _image_url_candidates(device):
            if is_allowed_image_url(candidate):
                return candidate
    except (AttributeError, TypeError, ValueError):
        # A test double or a message without these fields: no image.
        return None
    return None


def get_canonic_ids(
    device_list: DeviceUpdate_pb2.DevicesList,
) -> list[tuple[str, str]]:
    """Return (device_name, canonic_id) for devices in the list.

    Only returns the PRIMARY (first) canonical ID for each device.
    Android devices can have multiple canonical IDs (historical IDs from
    updates/resets), but we only want the current primary identifier.

    Defensive policy:
        * Handle Android, Fast Pair and other identifier shapes
          (``canonic_id_entries``).
        * Skip non-string/empty IDs to avoid downstream surprises.
        * Use only first valid ID per device to prevent duplicates.
    """
    result: list[tuple[str, str]] = []
    for device in getattr(device_list, "deviceMetadata", []):
        try:
            canonic_ids = canonic_id_entries(device)
        except Exception:
            # Fallback: no canonic IDs available for this device
            canonic_ids = []

        device_name = getattr(device, "userDefinedDeviceName", None) or ""

        for canonic_id in canonic_ids:
            cid = getattr(canonic_id, "id", None)
            if isinstance(cid, str) and cid:
                _LOGGER.debug(
                    "ID extraction: Using primary ID '%s' for device '%s'",
                    cid,
                    device_name,
                )
                result.append((device_name, cid))
                break  # Only use first (primary) canonical ID per device
    return result


# --------------------------------------------------------------------------------------
# Location extraction with contamination shielding
# --------------------------------------------------------------------------------------

# Tunables to keep behavior explicit and easily auditable
_NEAR_TS_TOLERANCE_S: float = 5.0  # semantic merge tolerance (seconds)

_ANCHOR_METADATA_KEYS: tuple[str, ...] = (
    "pair_date",
    "secrets_creation_date",
    "device_registration",
    "device_type_information",
    "encrypted_user_secrets",
    "identity_key",
    "identity_key_candidates",
    "encrypted_identity_key_candidates",
    "encrypted_identity_key",
    "owner_key_version",
    "time_anchors_debug",
    "metadata_only",
)

_DEVICE_STUB_KEYS: tuple[str, ...] = (
    "name",
    "id",
    "device_id",
    "encrypted_identity_key",
    "encrypted_account_key",
    "public_key_address",
    "owner_key_version",
    "device_type",
    "fast_pair_model_id",
    "manufacturer",
    "model",
    "trackable_components",
    "image_url",
    "latitude",
    "longitude",
    "altitude",
    "accuracy",
    "last_seen",
    "status",
    "status_code",
    "_report_hint",
    "is_own_report",
    "semantic_name",
    *_ANCHOR_METADATA_KEYS,
)


def _build_device_stub(device_name: str, canonic_id: str) -> dict[str, Any]:
    """Return a normalized, predictable stub for a device row.

    The stub ensures consistent keys across call sites and prevents
    accidental overwrites caused by missing keys.
    """
    return {
        "name": device_name,
        "id": canonic_id,
        "device_id": canonic_id,
        "encrypted_identity_key": None,
        "encrypted_account_key": None,
        "public_key_address": None,
        "owner_key_version": None,
        "device_type": None,
        "fast_pair_model_id": None,
        "manufacturer": None,
        "model": None,
        "trackable_components": None,
        "image_url": None,
        "latitude": None,
        "longitude": None,
        "altitude": None,
        "accuracy": None,
        "last_seen": None,
        "status": None,
        "status_code": None,
        "_report_hint": None,
        "is_own_report": None,
        "semantic_name": None,
        "pair_date": None,
        "secrets_creation_date": None,
        "device_registration": None,
        "device_type_information": None,
        "encrypted_user_secrets": None,
        "identity_key": None,
        "identity_key_candidates": None,
        "encrypted_identity_key_candidates": None,
        "time_anchors_debug": None,
        "metadata_only": None,
    }


def _normalize_location_dict(loc: dict[str, Any]) -> dict[str, Any]:
    """Coerce numeric fields to floats (when present) and drop invalid values.

    Only mutates a shallow copy. Unknown keys are preserved (e.g., `_report_hint`).

    Validation rules:
        - NaN/Inf values are dropped for all numeric fields.
        - accuracy < 0.001m is dropped: The Android Location API uses 0.0 as an error
          code meaning "no accuracy available". Modern dual-frequency GNSS can achieve
          sub-meter accuracy, so only the error code (0.0) is filtered. The REPORT is
          kept, but accuracy is treated as unmeasured (acc_rank = -inf in ranking).
        - "Null Island" coordinates (0.0, 0.0) are dropped: This location in the
          Atlantic Ocean is a common API default when no real location is available.
    """
    # Minimum valid accuracy threshold (1mm).
    # Only the error code 0.0 (and negative values) are filtered.
    # Modern dual-frequency GNSS can achieve sub-meter accuracy.
    _MIN_VALID_ACCURACY = 0.001

    out = dict(loc)
    for num_key in ("latitude", "longitude", "accuracy", "last_seen", "altitude"):
        val = out.get(num_key)
        if val is None:
            continue
        try:
            f = float(val)
            if not math.isfinite(f):
                out.pop(num_key, None)
            # accuracy < 0.001m is the error code (0.0 = "no accuracy").
            # We KEEP the report but REMOVE the accuracy key so it doesn't
            # corrupt ranking (acc_rank = -inf when accuracy is None).
            # Valid sub-meter values like 0.5m are preserved!
            elif num_key == "accuracy" and f < _MIN_VALID_ACCURACY:
                out.pop(num_key, None)
            else:
                out[num_key] = f
        except (TypeError, ValueError):
            out.pop(num_key, None)

    # "Null Island" filter: Coordinates at (0.0, 0.0) are in the Atlantic Ocean
    # and indicate a default/missing value from the API, not a real location.
    lat = out.get("latitude")
    lon = out.get("longitude")
    if lat is not None and lon is not None:
        # Use small epsilon for floating point comparison (covers 0.0 defaults)
        if abs(lat) < 0.0001 and abs(lon) < 0.0001:
            out.pop("latitude", None)
            out.pop("longitude", None)
            out.pop("accuracy", None)  # Without coordinates, accuracy is meaningless

    return out


def _normalize_timestamp(value: Any) -> int | None:
    """Return epoch seconds from primitive or Timestamp-like values.

    For *anchor* timestamps, treat unset/default values (0 / non-positive) as missing.
    """

    if value is None:
        return None

    # Protobuf Timestamp-like object
    if hasattr(value, "seconds"):
        try:
            seconds = int(getattr(value, "seconds"))
        except (TypeError, ValueError):
            return None
        return seconds if seconds > 0 else None

    try:
        seconds = int(value)
    except (TypeError, ValueError):
        return None

    return seconds if seconds > 0 else None


def _merge_dict_preserve_left(
    left: dict[str, Any], right: dict[str, Any]
) -> dict[str, Any]:
    """Merge two dicts without overwriting keys from the left dict."""

    merged = dict(left)
    for key, value in right.items():
        if key not in merged:
            merged[key] = value
    return merged


def _collect_anchor_metadata(
    location_candidates: list[dict[str, Any]],
) -> dict[str, Any]:
    """Union anchor/metadata keys across *all* candidates.

    This protects metadata-only candidates from being dropped when a different
    candidate wins the location ranking.
    """

    union: dict[str, Any] = {}
    for key in _ANCHOR_METADATA_KEYS:
        union[key] = None

    # Union strategy:
    # - timestamps: keep the first non-null positive value
    # - identity_key: keep the first non-null bytes value
    # - *_candidates: union lists (dedup, stable order)
    # - dict blobs: keep first; for time_anchors_debug merge (preserve-left)
    # - metadata_only: OR
    for cand in location_candidates:
        if not isinstance(cand, dict):
            continue

        # boolean
        if "metadata_only" in cand:
            union["metadata_only"] = bool(union.get("metadata_only")) or bool(
                cand.get("metadata_only")
            )

        for ts_key in ("pair_date", "secrets_creation_date"):
            if ts_key in cand:
                ts_val = _normalize_timestamp(cand.get(ts_key))
                if ts_val is not None and union.get(ts_key) is None:
                    union[ts_key] = ts_val

        # identity key material (convert bytes to hex string for consistency)
        if union.get("identity_key") is None:
            ik_val = cand.get("identity_key")
            if isinstance(ik_val, (bytes, bytearray)) and ik_val:
                union["identity_key"] = bytes(ik_val).hex()
            elif isinstance(ik_val, str) and ik_val:
                union["identity_key"] = ik_val

        # encrypted_identity_key (convert bytes to hex string for consistency)
        if union.get("encrypted_identity_key") is None:
            eik_val = cand.get("encrypted_identity_key")
            if isinstance(eik_val, (bytes, bytearray)) and eik_val:
                union["encrypted_identity_key"] = bytes(eik_val).hex()
            elif isinstance(eik_val, str) and eik_val:
                union["encrypted_identity_key"] = eik_val

        # owner_key_version (int)
        if union.get("owner_key_version") is None:
            okv = cand.get("owner_key_version")
            if isinstance(okv, int) and okv > 0:
                union["owner_key_version"] = okv

        # list unions
        for list_key in (
            "identity_key_candidates",
            "encrypted_identity_key_candidates",
        ):
            lst = cand.get(list_key)
            if not isinstance(lst, list) or not lst:
                continue
            existing = union.get(list_key)
            if not isinstance(existing, list):
                existing = []
            for item in lst:
                if isinstance(item, (bytes, bytearray)) and item:
                    b = bytes(item)
                    if b not in existing:
                        existing.append(b)
                # allow non-bytes items (diagnostics) but still dedup
                elif item not in existing:
                    existing.append(item)
            union[list_key] = existing

        # dict blobs (diagnostics)
        for dict_key in (
            "device_registration",
            "device_type_information",
            "encrypted_user_secrets",
        ):
            if union.get(dict_key) is None:
                d_val = cand.get(dict_key)
                if isinstance(d_val, dict) and d_val:
                    union[dict_key] = d_val

        # debug blob: merge without overwriting left keys
        dbg = cand.get("time_anchors_debug")
        if isinstance(dbg, dict) and dbg:
            existing_dbg = union.get("time_anchors_debug")
            if isinstance(existing_dbg, dict) and existing_dbg:
                union["time_anchors_debug"] = _merge_dict_preserve_left(
                    existing_dbg, dbg
                )
            else:
                union["time_anchors_debug"] = dbg

    return union


def _get_rank_tuple(n: dict[str, Any]) -> tuple[float, int, int, float, str]:
    """Create a sort key tuple prioritizing the freshest timestamp.

    Priority (high to low):
      1. Newer ``last_seen`` timestamp
      2. Source/Status: Owner > Crowdsourced > Aggregated > Unknown
         (BUT: is_own_report only trusted if accuracy is valid)
      3. Presence of coordinates (tie-breaker when timestamps/status match)
      4. Better accuracy (smaller is better)
      5. Deterministic tie-breaker string
    """
    # Pre-compute accuracy validity for status ranking decisions.
    # A report claiming is_own_report=True but with invalid/missing accuracy
    # (after normalization strips accuracy <= 0) is suspicious and should NOT
    # get the "own report" bonus. This prevents the January 2025 phantom bug.
    acc = n.get("accuracy")
    has_valid_accuracy = (
        isinstance(acc, (int, float)) and math.isfinite(float(acc)) and float(acc) > 0
    )

    # 1) Owner-Reports take precedence ONLY if accuracy is trustworthy
    is_own_flag = bool(n.get("is_own_report"))
    # Own report bonus requires valid accuracy (or no coordinates = semantic only)
    has_coords = isinstance(n.get("latitude"), (int, float)) and isinstance(
        n.get("longitude"), (int, float)
    )
    # Trust is_own_report if: (1) accuracy is valid, OR (2) no coordinates (semantic)
    is_own_trusted = is_own_flag and (has_valid_accuracy or not has_coords)

    # 2) Robustly determine status rank (String, Int, or via Hint)
    status_code = n.get("status_code")
    try:
        status_code_int = int(status_code) if status_code is not None else None
    except (TypeError, ValueError):
        status_code_int = None
    raw_status = n.get("status")
    if isinstance(raw_status, str):
        status_name = raw_status.strip().lower()
    elif isinstance(raw_status, (int, float)):
        try:
            status_name = Common_pb2.Status.Name(int(raw_status)).lower()
        except Exception:
            status_name = str(int(raw_status))
    else:
        status_name = ""

    hint = str(n.get("_report_hint") or "").strip().lower()

    # 3) Derive rank (multiple paths for robustness)
    # Use a sentinel object for robust enum comparisons
    _MISSING = object()
    cs = getattr(Common_pb2.Status, "CROWDSOURCED", _MISSING)
    ag = getattr(Common_pb2.Status, "AGGREGATED", _MISSING)
    if is_own_trusted:
        status_rank = 3
    elif (
        (cs is not _MISSING and status_code_int == cs)
        or "crowdsourced" in status_name
        or "in_all_areas" in status_name
        or hint == "in_all_areas"
    ):
        status_rank = 2
    elif (
        (ag is not _MISSING and status_code_int == ag)
        or "aggregated" in status_name
        or "high_traffic" in status_name
        or hint == "high_traffic"
    ):
        status_rank = 1
    else:
        status_rank = 0  # SEMANTIC/Unknown/Default

    # has_coords already computed above as boolean; convert to int for tuple
    has_coords_rank = 1 if has_coords else 0

    seen = n.get("last_seen")
    seen_rank = (
        float(seen)
        if isinstance(seen, (int, float)) and math.isfinite(float(seen))
        else float("-inf")
    )

    # accuracy <= 0 is physically impossible for GPS; treat as missing/worst rank.
    # Defense in depth: even if _normalize_location_dict didn't filter it.
    # (has_valid_accuracy already computed above; assert helps mypy)
    if has_valid_accuracy:
        assert acc is not None  # validated in has_valid_accuracy
        acc_rank = -float(acc)
    else:
        acc_rank = float("-inf")

    # Deterministic final tiebreaker: canonical content key (string).
    stable_key = "|".join(
        str(x)
        for x in (
            n.get("status_code", ""),
            n.get("status", ""),
            int(bool(n.get("is_own_report"))),
            n.get("last_seen", ""),
            n.get("latitude", ""),
            n.get("longitude", ""),
            n.get("accuracy", ""),
            n.get("semantic_name", ""),
        )
    )
    return (seen_rank, status_rank, has_coords_rank, acc_rank, stable_key)


def _select_best_location(
    cands: list[dict[str, Any]],
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Choose the most useful location from a list of candidates.

    This function normalizes all candidates once, then sorts them based on a
    clear priority hierarchy to find the single most relevant location report.

    Priority (high to low):
        1) Newer `last_seen` timestamp
        2) Status/Source (Owner > Crowdsourced > Aggregated)
        3) Presence of coordinates (tie-breaker when timestamps/status match)
        4) Better accuracy (smaller is better)
        5) Deterministic tie-breaker (canonical stable key)

    Returns:
        A tuple containing:
        - The single best location as a normalized dictionary, or None.
        - The complete list of all normalized candidates, which can be reused
          by downstream functions like semantic merging without re-processing.
    """
    if not cands:
        return None, []

    # Normalize once up front
    normed_cands: list[dict[str, Any]] = [
        _normalize_location_dict(c or {}) for c in cands
    ]

    # Sort using the new rank tuple which prioritizes recency over status
    normed_cands.sort(key=_get_rank_tuple, reverse=True)

    best_candidate = normed_cands[0]

    return dict(best_candidate), normed_cands


def _merge_semantics_if_near_ts(
    best: dict[str, Any],
    normed_cands: list[dict[str, Any]],
    *,
    tolerance_s: float = _NEAR_TS_TOLERANCE_S,
) -> dict[str, Any]:
    """Attach semantic labels and freshest timestamps to the best fix.

    This keeps the most useful coordinate payload while still promoting
    fresher semantic-only reports so downstream consumers perceive the update
    as new. When a semantic report outranks a coordinate fix, the latest
    available coordinates are borrowed back after the merge so spatial data
    remains populated.
    """

    def _extract_ts(raw_ts: Any) -> float:
        try:
            ts = float(raw_ts)
        except (TypeError, ValueError):
            return float("-inf")
        if not math.isfinite(ts) or ts <= 0:
            return float("-inf")
        return ts

    out = dict(best)

    # Extract best candidate's timestamp FIRST - used for identity protection.
    t_best = _extract_ts(out.get("last_seen"))

    # Track the freshest coordinate-bearing candidate so semantic-only entries can
    # still expose stable position data after the merge step.
    #
    # IDENTITY PROTECTION: Initialize to t_best (not -inf) so that lower-ranked
    # candidates with the SAME timestamp cannot "steal" coordinates from the best.
    # A lower-ranked entry must be STRICTLY newer to update coordinates.
    best_coordinate: dict[str, Any] | None = None
    best_coordinate_ts = t_best  # Protects against timestamp collision identity theft

    # Track the semantic label currently attached to the outgoing payload.
    semantic_label: str | None = None
    semantic_ts = float("-inf")
    if out.get("semantic_name"):
        semantic_label = str(out["semantic_name"])
        semantic_ts = _extract_ts(out.get("last_seen"))

    # Historical behaviour: borrow a semantic label very close to the coordinate
    # fix timestamp when none is present yet.
    if semantic_label is None and t_best > float("-inf"):
        best_label: str | None = None
        best_label_ts = float("-inf")
        min_delta = float("inf")
        for n in normed_cands:
            label = n.get("semantic_name")
            if not label:
                continue
            ts = _extract_ts(n.get("last_seen"))
            if ts == float("-inf"):
                continue
            delta = abs(ts - t_best)
            if delta <= tolerance_s and delta < min_delta:
                best_label = str(label)
                best_label_ts = ts
                min_delta = delta
        if best_label is not None:
            semantic_label = best_label
            semantic_ts = best_label_ts

    latest_seen = t_best
    latest_semantic_label = semantic_label
    latest_semantic_ts = semantic_ts

    for n in normed_cands:
        ts = _extract_ts(n.get("last_seen"))
        latest_seen = max(latest_seen, ts)

        # Use strict > to preserve sort order: when timestamps are equal,
        # the first entry (already ranked higher by _get_rank_tuple) wins.
        # Using >= would cause "last-write-wins" and prefer worse entries.
        if (
            isinstance(n.get("latitude"), (int, float))
            and isinstance(n.get("longitude"), (int, float))
            and ts > best_coordinate_ts
        ):
            best_coordinate = n
            best_coordinate_ts = ts

        label = n.get("semantic_name")
        if label:
            if ts > latest_semantic_ts:
                latest_semantic_label = str(label)
                latest_semantic_ts = ts
            elif latest_semantic_label is None and ts == latest_semantic_ts:
                latest_semantic_label = str(label)

    if latest_seen > float("-inf"):
        out["last_seen"] = latest_seen

    if latest_semantic_label:
        out["semantic_name"] = latest_semantic_label

    if best_coordinate is not None:
        for coord_field in ("latitude", "longitude", "accuracy", "altitude"):
            value = best_coordinate.get(coord_field)
            if value is not None:
                out[coord_field] = value

    return out


def get_devices_with_location(
    device_list: DeviceUpdate_pb2.DevicesList,
    *,
    cache: TokenCache | None = None,
    emit_canonicless_diagnostics: bool = False,
    phone_id_for: Callable[[int], str] | None = None,
) -> list[dict[str, Any]]:
    """Extract one consolidated row per canonic device ID from a device list.

    This function serves as a robust barrier against data contamination by
    ensuring its output is always clean, consistent, and predictable. When a
    real TokenCache instance is provided, encrypted location payloads are
    decrypted; otherwise the function returns sanitized stubs without
    attempting the decrypt workflow.

    Guarantees:
        * **One Row Per ID**: Returns exactly one dictionary per unique canonic ID,
          preventing duplicate entries from overwriting valid data downstream.
        * **Deterministic Selection**: If multiple location reports are embedded
          for a single device, it deterministically selects the single best one.
        * **Consistent Shape**: Returned dictionaries always contain the same set of
          keys (defined in `_DEVICE_STUB_KEYS`), preventing `KeyError` exceptions
          in consumer code.
        * **Data Hygiene**: All numeric fields are coerced to `float`, validated
          for finiteness (no `NaN`/`Inf`), and sanitized before being returned.

    Args:
        device_list: The decoded ``DevicesList`` to extract rows from.
        cache: Optional ``TokenCache``; when provided, encrypted payloads are
            decrypted, otherwise sanitized stubs are returned.
        emit_canonicless_diagnostics: Command-Query-Separation gate. The function
            runs more than once per poll (a capability probe in ``_build_can_ring_index`` and
            the main poll in ``_process_device_list_response``). Only the main poll passes ``True`` and
            is allowed to emit the canonicless drop diagnostics (DEBUG lines, the
            aggregate count WARNING) and to mutate the module-level visibility/count
            guards. The probe pass keeps the default ``False`` and stays silent and
            side-effect free, so the main poll reads the genuine previous-poll
            visibility set instead of one the probe already overwrote. Pure row
            extraction (the query) is identical for both values.
        phone_id_for: Maps the Android ID of a phone listed without a canonical ID
            (``canonicless_android_id``) to its row id. With it, such a phone gets
            one row (``locate_route="phone"``) that counts as visible and not as a
            canonicless drop. Without it (capability probe, CLI, no per-entry key)
            the phone drops as before.

    Returns:
        A list of device data dictionaries. Fields may be `None` if no valid
        data was found, but the key structure is always consistent.
    """
    # Lazy import keeps module import-time light and avoids heavy dependencies if unused.
    try:
        from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.decrypt_locations import (  # noqa: E501
            decrypt_location_response_locations as _decrypt_locations,
        )
    except Exception:
        # If the decrypt layer is unavailable, return stubs only.
        decrypt_location_response_locations: _DecryptLocationsCallable | None = None
    else:
        decrypt_location_response_locations = _decrypt_locations

    results: list[dict[str, Any]] = []

    # Entry scope for the canonicless-device guard: cache.entry_id keeps two config
    # entries from silencing each other's diagnostics. None in stub mode (cache absent).
    entry_scope = getattr(cache, "entry_id", None) or "<no-entry>"

    # Count devices Google returned without a usable canonical ID in this call, so the
    # default-visible WARNING can report an aggregate count instead of per-device names.
    canonicless_count = 0

    # Transition-independent canonicless tally for the diagnostics aggregate (P1-2),
    # kept separate from canonicless_count (which is warn-worthy AND transition-aware).
    # total == benign + warn; warn counts the tracker-shaped (not-benign) drops only.
    canonicless_total = 0
    canonicless_benign = 0
    canonicless_warn = 0
    # Names and kinds behind those drops, for the stale-device removal (S-R3d).
    canonicless_names: dict[tuple[str, str], int] = {}

    # Names emitted (visible) in THIS run, captured to rebuild the visibility-transition
    # map after the loop. Compared against the previous run's set, never the running one.
    emitted_names_this_run: set[str] = set()
    # Only the main poll reads (and below, rewrites) the cross-poll visibility set. The
    # capability probe pass (emit_canonicless_diagnostics=False) short-circuits to an empty
    # set so it neither sees nor mutates the transition state (CQS).
    previously_visible_names = (
        _visible_device_names_by_entry.get(entry_scope, set())
        if emit_canonicless_diagnostics
        else set()
    )

    for device in getattr(device_list, "deviceMetadata", []):
        # Resolve canonic IDs for this device (Android vs. generic path)
        # FIX: For phones (IDENTIFIER_ANDROID), use only the FIRST canonical ID.
        # Phones can have multiple canonical IDs in the array (e.g., after re-pairing),
        # but only the first/primary ID should be used to avoid creating duplicate
        # device entries. This matches fcm_receiver_ha._extract_canonic_id_from_response().
        is_android_device = False
        try:
            is_android_device = (
                device.identifierInformation.type == DeviceUpdate_pb2.IDENTIFIER_ANDROID
            )
            all_ids = canonic_id_entries(device)
            if is_android_device:
                # Use only the first canonical ID for phones to prevent duplicates
                canonic_ids = all_ids[:1] if all_ids else []
            else:
                canonic_ids = all_ids
        except Exception:
            canonic_ids = []

        device_name = getattr(device, "userDefinedDeviceName", None) or ""

        if _LOGGER.isEnabledFor(logging.DEBUG):
            debug_fields = [f.name for f, _ in device.ListFields()]
            _LOGGER.debug("Device '%s' raw fields: %s", device_name, debug_fields)

            if device.HasField("information"):
                info_fields = [f.name for f, _ in device.information.ListFields()]
                _LOGGER.debug("  -> information fields: %s", info_fields)

                if device.information.HasField("locationInformation"):
                    loc_fields = [
                        f.name
                        for f, _ in device.information.locationInformation.ListFields()
                    ]
                    _LOGGER.debug("    -> locationInformation fields: %s", loc_fields)

            # Unknown fields are reported by `parse_device_list_protobuf`
            # through `log_unknown_fields` (AGENTS.md section 5, Schema-drift
            # diagnostics), not here.

            if emit_canonicless_diagnostics and not _usable_id_count(canonic_ids):
                # Structure only, never ID values; the device name stays at
                # DEBUG. Which identifier branch Google filled for a device
                # whose read entries yield no row in the loop below
                # (BSkando/GoogleFindMy-HA#224, hypothesis "ID in the other
                # branch"). Not on the capability probe pass, like the other
                # canonicless output.
                id_type, has_phone_info, phone_ids, generic_ids = _identifier_structure(
                    device
                )
                _LOGGER.debug(
                    "Device '%s' IDENTIFIER STRUCTURE: type=%s, "
                    "has_phoneInformation=%s, phoneInformation.canonicIds=%d, "
                    "canonicIds=%d",
                    device_name,
                    id_type,
                    has_phone_info,
                    phone_ids,
                    generic_ids,
                )

        # Try decryption ONCE per device; share across all its canonic IDs
        location_candidates: list[dict[str, Any]] = []
        encrypted_identity_key = None
        owner_key_version = None
        device_type = None
        fast_pair_model_id: str | None = None
        manufacturer: str | None = None
        model: str | None = None
        trackable_components: int | None = None
        image_url = image_url_of(device)
        pair_date: int | None = None
        secrets_creation_date: int | None = None
        encrypted_account_key: str | None = None
        public_key_address: str | None = None
        if decrypt_location_response_locations is not None and cache is not None:
            try:
                if device.HasField("information") and device.information.HasField(
                    "locationInformation"
                ):
                    locinfo = device.information.locationInformation
                    has_reports = False
                    if locinfo.HasField("reports"):
                        r = locinfo.reports
                        # Either network reports exist, or a 'recentLocation' is set
                        if r.HasField("recentLocationAndNetworkLocations"):
                            rn = r.recentLocationAndNetworkLocations
                            has_reports = (
                                rn.HasField("recentLocation")
                                or len(getattr(rn, "networkLocations", [])) > 0
                            )

                    if has_reports:
                        mock_device_update = DeviceUpdate_pb2.DeviceUpdate()
                        mock_device_update.deviceMetadata.CopyFrom(device)
                        location_candidates = (
                            decrypt_location_response_locations(
                                mock_device_update,
                                cache=cache,
                            )
                            or []
                        )
            except Exception as err:
                # Defensive: decryption issues must not break the whole list, but log
                # the root cause so users can debug key or parsing mismatches.
                # The device list is refreshed without a user action (every
                # DEVICE_LIST_POLL_INTERVAL), so records at INFO and above name the
                # device by its canonical IDs and the display name goes to a DEBUG
                # companion (AGENTS.md section 5 (b)).
                ids_text = (
                    ", ".join(
                        str(getattr(canonic_id, "id", "")) for canonic_id in canonic_ids
                    )
                    or "<none>"
                )
                _LOGGER.warning(
                    "Failed to decrypt location for device with IDs %s: %s",
                    ids_text,
                    err,
                    exc_info=err,
                )
                _LOGGER.debug(
                    "Decrypt failure above concerns '%s' (IDs: %s)",
                    device_name or "<unknown>",
                    ids_text,
                )
                location_candidates = []

        registration = _list_registration(device)
        if registration is not None:
            encrypted_user_secrets = registration.encryptedUserSecrets

            if encrypted_user_secrets.encryptedIdentityKey:
                encrypted_identity_key = (
                    encrypted_user_secrets.encryptedIdentityKey.hex()
                )

            # NOTE: In Proto3, non-optional scalar fields (int32) do not support
            # HasField(). Accessing them directly returns 0 if unset.
            # The default 0 means "unset" and becomes None, as the
            # candidate union above already does.
            owner_key_version = proto3_number_or_none(
                encrypted_user_secrets.ownerKeyVersion
            )

            if registration.HasField("deviceTypeInformation"):
                device_type = registration.deviceTypeInformation.deviceType

            raw_fast_pair_model_id = getattr(registration, "fastPairModelId", None)
            if isinstance(raw_fast_pair_model_id, str):
                fast_pair_model_id = raw_fast_pair_model_id or None
            elif isinstance(raw_fast_pair_model_id, (bytes, bytearray)):
                try:
                    fast_pair_model_id = raw_fast_pair_model_id.decode() or None
                except UnicodeDecodeError:
                    fast_pair_model_id = raw_fast_pair_model_id.hex()

            raw_manufacturer = getattr(registration, "manufacturer", None)
            if isinstance(raw_manufacturer, str):
                raw_manufacturer = raw_manufacturer.strip()
                manufacturer = raw_manufacturer or None

            raw_model = getattr(registration, "model", None)
            if isinstance(raw_model, str):
                raw_model = raw_model.strip()
                model = raw_model or None

            trackable_components = trackable_components_of(registration)

            # Anchor timestamps used for relative EID timebases
            # - pairDate is a scalar proto3 field: default 0 means "unset"
            raw_pair_date: Any = getattr(registration, "pairDate", None)
            try:
                if isinstance(raw_pair_date, (int, float)) and raw_pair_date > 0:
                    pair_date = int(raw_pair_date)
            except (TypeError, ValueError):
                pair_date = None

            # - creationDate is a Timestamp message: avoid treating an unset/default Timestamp as epoch (0)
            raw_creation_date_seconds: Any = None
            try:
                if encrypted_user_secrets.HasField("creationDate"):
                    creation_date_obj: Any | None = getattr(
                        encrypted_user_secrets, "creationDate", None
                    )
                    raw_creation_date_seconds = getattr(
                        creation_date_obj, "seconds", None
                    )
            except (ValueError, AttributeError):
                creation_date_obj = getattr(
                    encrypted_user_secrets, "creationDate", None
                )
                raw_creation_date_seconds = (
                    getattr(creation_date_obj, "seconds", None)
                    if creation_date_obj is not None
                    else None
                )

            try:
                if (
                    isinstance(raw_creation_date_seconds, (int, float))
                    and raw_creation_date_seconds > 0
                ):
                    secrets_creation_date = int(raw_creation_date_seconds)
            except (TypeError, ValueError):
                secrets_creation_date = None

            raw_encrypted_account_key = getattr(
                encrypted_user_secrets, "encryptedAccountKey", None
            )
            if isinstance(raw_encrypted_account_key, (bytes, bytearray)) and (
                raw_encrypted_account_key
            ):
                encrypted_account_key = bytes(raw_encrypted_account_key).hex()

            raw_public_key_address = getattr(
                encrypted_user_secrets, "encryptedSha256AccountKeyPublicAddress", None
            )
            if isinstance(raw_public_key_address, (bytes, bytearray)) and (
                raw_public_key_address
            ):
                public_key_address = bytes(raw_public_key_address).hex()

        # A Fast Pair entry (type 5) lists its device type and model only in the
        # Fast Pair record (field 10); its keys are never read from there.
        is_fast_pair = _is_fast_pair_entry(device)
        if is_fast_pair:
            fast_pair_registration = getattr(
                fast_pair_record_of(device), "deviceRegistration", None
            )
            if fast_pair_registration is not None:
                if fast_pair_registration.HasField("deviceTypeInformation"):
                    device_type = (
                        fast_pair_registration.deviceTypeInformation.deviceType
                    )
                fast_pair_model = _trimmed_or_none(fast_pair_registration.model)
                model = model or fast_pair_model

        # --- DIAGNOSTIC: FIND HIDDEN KEYS ---
        # Phones (IDENTIFIER_ANDROID) and similar devices may not have keys in the
        # device listing payload, but keys ARE available via the Locate flow (FCM).
        # Only warn for tracker-like devices that unexpectedly lack keys.
        #
        # This whole block is a diagnostic (logging only, no row/return effect), so it is
        # gated to the main poll (emit_canonicless_diagnostics=True) for the same CQS
        # reason as the canonicless drop diagnostics below: get_devices_with_location runs
        # twice per poll (capability probe + main poll), and an ungated dump here would
        # duplicate the "Missing Key" WARNING once per poll for every keyless tracker on
        # the probe pass. The probe pass stays diagnostically silent.
        if emit_canonicless_diagnostics and not encrypted_identity_key:
            ids_str = ", ".join(
                [str(getattr(canonic_id, "id", "")) for canonic_id in canonic_ids]
            )

            # Check if device has reduced fields (no 'information' block)
            # Note: is_android_device is already set at the top of the device loop
            has_information_block = device.HasField("information")

            # Phone devices legitimately don't have keys in list_devices - this is expected.
            # The keys are provided via the Locate flow (FCM response) instead.
            if is_android_device or not has_information_block:
                _LOGGER.debug(
                    "Device '%s' has no key in listing (expected for phones/Android devices); "
                    "keys will be obtained via Locate flow. (IDs: %s)",
                    device_name,
                    ids_str,
                )
            else:
                # For tracker devices that should have keys but don't, log at WARNING.
                # This runs on every unattended device list refresh, so the WARNING
                # names the device by its canonical IDs and the display name goes to
                # a DEBUG companion (AGENTS.md section 5 (b)).
                _LOGGER.warning(
                    "DEBUG STRUCTURE: Missing Key for device (IDs: %s)",
                    ids_str or "<none>",
                )
                _LOGGER.debug(
                    "Missing-key device above is '%s' (IDs: %s)",
                    device_name,
                    ids_str or "<none>",
                )

                # Level 1
                fields = [f.name for f, _ in device.ListFields()]
                _LOGGER.warning(" -> Device fields: %s", fields)

                if device.HasField("information"):
                    info = device.information
                    _LOGGER.warning(
                        " -> Info fields: %s", [f.name for f, _ in info.ListFields()]
                    )

                    if info.HasField("deviceRegistration"):
                        reg = info.deviceRegistration
                        _LOGGER.warning(
                            " -> Registration fields: %s",
                            [f.name for f, _ in reg.ListFields()],
                        )

                        if reg.HasField("encryptedUserSecrets"):
                            sec = reg.encryptedUserSecrets
                            _LOGGER.warning(
                                " -> Secrets fields: %s",
                                [f.name for f, _ in sec.ListFields()],
                            )
        # ------------------------------------

        # If decryption yielded results, select the best one and keep normalized list.
        if location_candidates:
            best, normed = _select_best_location(location_candidates)
            if best:
                best = _merge_semantics_if_near_ts(best, normed)
        else:
            best, normed = None, []

        # Collect anchor/metadata keys across all candidates to avoid dropping metadata-only payloads.
        anchor_union = _collect_anchor_metadata(location_candidates)
        if pair_date is not None:
            anchor_union["pair_date"] = pair_date
        if secrets_creation_date is not None:
            anchor_union["secrets_creation_date"] = secrets_creation_date

        # Record provenance hints for later refactoring-robust testing/debugging.
        if pair_date is not None or secrets_creation_date is not None:
            dbg = anchor_union.get("time_anchors_debug")
            if not isinstance(dbg, dict):
                dbg = {}
            if pair_date is not None:
                dbg.setdefault("pair_date_source", "device_registration.proto")
            if secrets_creation_date is not None:
                dbg.setdefault(
                    "secrets_creation_date_source", "encrypted_user_secrets.proto"
                )
            anchor_union["time_anchors_debug"] = dbg

        # A name source for a new device without a name of its own: the model of
        # the list or the Fast Pair record, taken before the phone record joins
        # in, because a phone model is never a device name.
        name_from_model = model
        # Only rows per canonical ID take these values here; a phone without one
        # reads its record in ``_build_phone_row``, so it is parsed once.
        if canonic_ids:
            phone_manufacturer, phone_model = phone_manufacturer_model(device)
            manufacturer = manufacturer or phone_manufacturer
            model = model or phone_model

        # Emit **exactly one** row per canonic ID.
        emitted_for_device = 0
        for canonic in canonic_ids:
            cid = getattr(canonic, "id", None)
            if not (isinstance(cid, str) and cid):
                continue

            row = _build_device_stub(device_name, cid)
            row["encrypted_identity_key"] = encrypted_identity_key
            row["owner_key_version"] = owner_key_version
            row["device_type"] = device_type
            row["fast_pair_model_id"] = fast_pair_model_id
            row["manufacturer"] = manufacturer
            row["model"] = model
            row["name_from_model"] = name_from_model
            row["trackable_components"] = trackable_components
            row["image_url"] = image_url
            row["pair_date"] = pair_date
            row["secrets_creation_date"] = secrets_creation_date
            row["encrypted_account_key"] = encrypted_account_key
            row["public_key_address"] = public_key_address
            if is_fast_pair:
                row["identifier_type"] = "fastpair"
            # Apply anchor/metadata union after identity fields are set (and after location merge below)

            if best:
                # best already normalized by selection; merge only known keys
                for k in _DEVICE_STUB_KEYS:
                    if k in best and best[k] is not None:
                        row[k] = best[k]
                # Ensure device identity fields are not overwritten by nested payloads
                row["name"] = device_name
                row["id"] = cid
                row["device_id"] = cid

            # Ensure anchor/metadata keys survive location ranking and do not get overwritten by defaults.
            for k in _ANCHOR_METADATA_KEYS:
                v = anchor_union.get(k)
                if v is not None:
                    row[k] = v

            _apply_sound_fields(row, device)
            results.append(row)
            emitted_for_device += 1

        if emitted_for_device == 0 and phone_id_for is not None:
            phone_row = _build_phone_row(device, device_name, phone_id_for)
            if phone_row is not None:
                results.append(phone_row)
                emitted_for_device = 1

        if emitted_for_device > 0:
            # Remember this device as visible this run so a later disappearance can be
            # told apart from a device that was never shown (the transition discriminator).
            emitted_names_this_run.add(device_name)
        elif emit_canonicless_diagnostics:
            # Google returned this device without a usable canonical ID, so no row was
            # emitted and it silently vanishes from Home Assistant. Emitting the drop
            # diagnostics is a query-side concern gated to the main poll: the capability
            # probe pass (emit_canonicless_diagnostics=False) skips this whole branch, so
            # it neither logs nor advances the count. Severity tracks actionability: a
            # benign class (an Android phone, or a reduced listing with no 'information'
            # block such as a Bluetooth accessory) is not warn-worthy for its class (a
            # guess from the payload shape, see the else branch below), so it only logs at
            # DEBUG. It becomes warn-worthy only when it is tracker-shaped (has an
            # 'information' block and is not Android) OR when it was visible in the
            # previous run and is now gone (a real regression). The per-device name stays
            # at DEBUG (AGENTS.md privacy guidance); the default-visible tier is the count
            # WARNING below.
            # has_information_block is recomputed locally because the binding above lives
            # inside the `if not encrypted_identity_key:` block and is not in scope when a
            # key was present.
            has_information_block = device.HasField("information")
            benign = is_android_device or not has_information_block

            # Transition-independent diagnostics tally (P1-2): every canonicless
            # drop counts once into total, then into benign or warn purely by
            # class (no was_visible component). Deliberately decoupled from the
            # warn_worthy logic below so the aggregate is deterministic per poll.
            canonicless_total += 1
            if device_name:
                if is_android_device:
                    kind = CANONICLESS_KIND_ANDROID
                elif not has_information_block:
                    kind = CANONICLESS_KIND_NO_INFORMATION
                else:
                    kind = CANONICLESS_KIND_TRACKER
                key = (device_name, kind)
                canonicless_names[key] = canonicless_names.get(key, 0) + 1
            if benign:
                canonicless_benign += 1
            else:
                canonicless_warn += 1

            was_visible = device_name in previously_visible_names
            warn_worthy = (not benign) or was_visible

            if warn_worthy:
                canonicless_count += 1
                _LOGGER.debug(
                    "Device '%s' was returned without a canonical ID and is not shown "
                    "in Home Assistant. Make it findable again in the Find My Device app "
                    "(or your Google account), then reload the integration.",
                    device_name or "<unnamed>",
                )
            else:
                # Benign class (an Android phone, or a listing without an
                # 'information' block): not warn-worthy, so DEBUG only and no
                # remediation hint ("reload"/"findable again"). The class is
                # inferred from the payload shape and can be wrong: a device that
                # Find My Device locates or rings on its own also lands here
                # (BSkando/GoogleFindMy-HA#224, a Wear OS watch), so the line asks
                # for a report with the IDENTIFIER STRUCTURE line logged above.
                _LOGGER.debug(
                    "Device '%s' was returned without a canonical ID in this listing "
                    "and is not shown as its own entity. This happens for Android phones "
                    "without a usable Android ID or before the per-account phone key is "
                    "available, and for accessories listed without an 'information' block. If this device is not a "
                    "phone or tablet and Find My Device can locate or ring it on its "
                    "own, please open an issue and include the 'IDENTIFIER STRUCTURE' "
                    "line for it.",
                    device_name or "<unnamed>",
                )

    # Diagnostics emission and the cross-poll guard mutations are gated to the main poll
    # (emit_canonicless_diagnostics=True). The capability probe pass returns here without
    # touching either module-level map, so the main poll always reads a previous-poll
    # visibility set that the probe has not overwritten (CQS).
    if emit_canonicless_diagnostics:
        # Rebuild the per-entry visibility set from the names emitted in THIS run, strictly
        # after the device loop so the transition check inside the loop compared against
        # the PREVIOUS run's set. Dropped devices (no row emitted) are intentionally
        # excluded, so a device that disappears next run is recognised as a "was visible,
        # now gone" transition exactly once.
        _visible_device_names_by_entry[entry_scope] = emitted_names_this_run

        # Publish the transition-independent diagnostics tally for this entry,
        # set absolutely from this poll (the coordinator reads it per poll). The
        # probe pass skips this block, so only the main poll writes the counts.
        _canonicless_counts_by_entry[entry_scope] = {
            "total": canonicless_total,
            "benign": canonicless_benign,
            "warn": canonicless_warn,
        }
        _canonicless_name_counts_by_entry[entry_scope] = canonicless_names

        if canonicless_count:
            # Default-visible aggregate: report only how many devices are affected, never
            # their names. Re-arm per entry whenever the affected-device COUNT changes:
            # compare against this entry's last warned count, so a stable count warns once
            # while any change (a device dropped or recovered) re-surfaces it, including a
            # count that returns to an earlier value (1 -> 2 -> 1), which a lifetime set of
            # every count ever seen would wrongly suppress.
            last_count = _last_canonicless_count_by_entry.get(entry_scope)
            if last_count != canonicless_count:
                _last_canonicless_count_by_entry[entry_scope] = canonicless_count
                _LOGGER.warning(
                    "%d device(s) returned by Google without a canonical ID are not shown "
                    "in Home Assistant. Enable debug logging for "
                    "custom_components.googlefindmy to see which devices are affected, then "
                    "make them findable again in the Find My Device app (or your Google "
                    "account) and reload the integration.",
                    canonicless_count,
                )
        else:
            # This entry currently has no affected devices: forget its last count so a
            # later drop re-surfaces the warning even if the count returns to a
            # pre-recovery value. Keeps the guard scoped to entries that are affected.
            _last_canonicless_count_by_entry.pop(entry_scope, None)

    return results


# --------------------------------------------------------------------------------------
# Dev print helpers
# --------------------------------------------------------------------------------------


def print_location_report_upload_protobuf(hex_string: str) -> None:
    msg = _redacted_copy(parse_location_report_upload_protobuf(hex_string))
    try:
        s = _get_text_format().MessageToString(
            msg, message_formatter=custom_message_formatter
        )
    except TypeError:
        s = _get_text_format().MessageToString(msg)
    print(s)


def print_device_update_protobuf(hex_string: str) -> None:
    msg = _redacted_copy(parse_device_update_protobuf(hex_string))
    try:
        s = _get_text_format().MessageToString(
            msg, message_formatter=custom_message_formatter
        )
    except TypeError:
        s = _get_text_format().MessageToString(msg)
    print(s)


def print_device_list_protobuf(hex_string: str) -> None:
    msg = _redacted_copy(parse_device_list_protobuf(hex_string))
    try:
        s = _get_text_format().MessageToString(
            msg, message_formatter=custom_message_formatter
        )
    except TypeError:
        s = _get_text_format().MessageToString(msg)
    print(s)


# --------------------------------------------------------------------------------------
# Developer entry point (protobuf regen + sample dumps)
# --------------------------------------------------------------------------------------

if __name__ == "__main__":
    # dev-only import to avoid hard dependency at runtime
    from custom_components.googlefindmy.example_data_provider import (
        get_example_data,
    )

    # Recompile (developer convenience)
    try:
        subprocess.run(
            ["protoc", "--python_out=.", "ProtoDecoders/Common.proto"],
            cwd="../",
            check=True,
        )
        subprocess.run(
            ["protoc", "--python_out=.", "ProtoDecoders/DeviceUpdate.proto"],
            cwd="../",
            check=True,
        )
        subprocess.run(
            ["protoc", "--python_out=.", "ProtoDecoders/LocationReportsUpload.proto"],
            cwd="../",
            check=True,
        )
        subprocess.run(
            ["protoc", "--pyi_out=.", "ProtoDecoders/Common.proto"],
            cwd="../",
            check=True,
        )
        subprocess.run(
            ["protoc", "--pyi_out=.", "ProtoDecoders/DeviceUpdate.proto"],
            cwd="../",
            check=True,
        )
        subprocess.run(
            ["protoc", "--pyi_out=.", "ProtoDecoders/LocationReportsUpload.proto"],
            cwd="../",
            check=True,
        )
    except FileNotFoundError:
        print("protoc not found. Skipping proto regeneration.")
    except subprocess.CalledProcessError as e:
        print(f"protoc failed: {e}")

    print("\n ------------------- \n")

    print("Device List: ")
    print_device_list_protobuf(get_example_data("sample_nbe_list_devices_response"))

    print("Own Report: ")
    print_location_report_upload_protobuf(get_example_data("sample_own_report"))

    print("\n ------------------- \n")

    print("Not Own Report: ")
    print_location_report_upload_protobuf(get_example_data("sample_foreign_report"))

    print("\n ------------------- \n")

    print("Device Update: ")
    print_device_update_protobuf(get_example_data("sample_device_update"))
