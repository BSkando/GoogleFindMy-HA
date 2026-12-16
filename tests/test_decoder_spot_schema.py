# tests/test_decoder_spot_schema.py
"""The Spot schema additions must not endanger the device-list parse path.

A declared ``string`` or message field raises ``DecodeError`` on foreign content,
and the parser turns that into a failure of the whole device list. New
length-delimited fields on this path are therefore ``bytes``.
"""

from __future__ import annotations

import base64
import functools
import logging
import re
import struct
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace

import pytest
from google.protobuf.unknown_fields import UnknownFieldSet

from custom_components.googlefindmy.ProtoDecoders import (
    Common_pb2,
    DeviceUpdate_pb2,
    LocationReportsUpload_pb2,
    decoder,
)
from google.protobuf import descriptor as _descriptor
from google.protobuf.descriptor import Descriptor
from google.protobuf.message import DecodeError, Message
from tests.helpers import fastpair_wire

_TYPE_MESSAGE = _descriptor.FieldDescriptor.TYPE_MESSAGE
_TYPE_STRING = _descriptor.FieldDescriptor.TYPE_STRING
_TYPE_BYTES = _descriptor.FieldDescriptor.TYPE_BYTES

# Length-delimited fields on the parse path that predate the Spot additions and
# keep their declared type. Anything else on this path must be `bytes`.
_PARSE_PATH_DECLARED_BEFORE = frozenset(
    {
        "AccessInformation.email",
        "CanonicId.id",
        "CanonicIds.canonicId",
        "DeviceInformation.accessInformation",
        "DeviceInformation.deviceRegistration",
        "DeviceInformation.locationInformation",
        "DeviceMetadata.identifierInformation",
        "DeviceMetadata.imageInformation",
        "DeviceMetadata.information",
        "DeviceMetadata.userDefinedDeviceName",
        "DeviceRegistration.deviceTypeInformation",
        "DeviceRegistration.encryptedUserSecrets",
        "DeviceRegistration.fastPairModelId",
        "DeviceRegistration.manufacturer",
        "DeviceRegistration.model",
        "DeviceUpdate.deviceMetadata",
        "DeviceUpdate.fcmMetadata",
        "DeviceUpdate.requestMetadata",
        "DevicesList.deviceMetadata",
        "EncryptedUserSecrets.creationDate",
        "ExecuteActionRequestMetadata.fmdClientUuid",
        "ExecuteActionRequestMetadata.gcmRegistrationId",
        "ExecuteActionRequestMetadata.requestUuid",
        "GcmCloudMessagingIdProtobuf.id",
        "GeoLocation.encryptedReport",
        "IdentitfierInformation.canonicIds",
        "IdentitfierInformation.phoneInformation",
        "ImageInformation.imageUrl",
        "LocationInformation.reports",
        "LocationReport.geoLocation",
        "LocationReport.semanticLocation",
        "LocationsAndTimestampsWrapper.recentLocationAndNetworkLocations",
        "PhoneInformation.canonicIds",
        "RecentLocationAndNetworkLocations.networkLocationTimestamps",
        "RecentLocationAndNetworkLocations.networkLocations",
        "RecentLocationAndNetworkLocations.recentLocation",
        "RecentLocationAndNetworkLocations.recentLocationTimestamp",
        "RequestMetadata.responseTime",
        "SemanticLocation.locationName",
    }
)

_NEW_BYTES_FIELDS: dict[str, tuple[str, ...]] = {
    "DeviceMetadata": (
        "supportedActions",
        "phoneInformation",
        # Observed on 2026-11-10; named after the Fast Pair entry that carries it.
        "fastPairInformation",
        # Observed on 2026-11-10, meaning unknown.
        "metadataField11",
        "fetchTime",
        "metadataField13",
    ),
    "ImageInformation": ("componentImages",),
    "AccessInformation": ("sharingKeys",),
    "DeviceRegistration": (
        "canonicId",
        "capabilities",
        "ringKey",
        "recoveryKey",
        "keyRotationInformation",
        "unwantedTrackingKey",
        "lostModeInformation",
        "firstSecretsCreationDate",
        # Observed on 2026-11-10, meaning unknown.
        "registrationField15",
        "registrationField38",
        "registrationField40",
    ),
    "DeviceTypeInformation": (
        "userDefinedName",
        "deviceComponentsInformation",
        "contactInfo",
        "componentDetails",
    ),
    "EncryptedUserSecrets": ("sharingKeys", "previousEikDate"),
    "SemanticLocation": ("semanticLocationIdentifier",),
    # Observed on 2026-11-10; named after the Fast Pair entry that carries it.
    "IdentitfierInformation": ("fastPairInformation",),
    # Observed on 2026-11-30 in sound acknowledgement pushes, meaning unknown.
    "LocationInformation": ("locationInformationField1", "locationInformationField2"),
}

# Foreign content: invalid UTF-8, then a truncated length-delimited field.
_GARBAGE = (b"\xff\xfe\xfd", b"\x0a\x7f\x01")


def _walk_parse_path() -> Iterator[_descriptor.FieldDescriptor]:
    seen: set[str] = set()
    pending: list[Descriptor] = [
        DeviceUpdate_pb2.DevicesList.DESCRIPTOR,
        DeviceUpdate_pb2.DeviceUpdate.DESCRIPTOR,
    ]
    while pending:
        message = pending.pop()
        if message.full_name in seen:
            continue
        seen.add(message.full_name)
        for field in message.fields:
            yield field
            if field.type == _TYPE_MESSAGE:
                pending.append(field.message_type)


def _field_tag(number: int) -> bytes:
    value = number << 3 | 2
    out = bytearray()
    while value > 0x7F:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _length_delimited(number: int, payload: bytes) -> bytes:
    length = len(payload)
    assert length < 0x80
    return _field_tag(number) + bytes((length,)) + payload


def _message_with_field(message_cls: type, field_name: str, payload: bytes) -> bytes:
    number: int = message_cls.DESCRIPTOR.fields_by_name[field_name].number
    return _length_delimited(number, payload)


def test_new_length_delimited_fields_on_parse_path_are_bytes() -> None:
    """A new string or message field here could fail the whole device list."""
    offenders = sorted(
        field.full_name
        for field in _walk_parse_path()
        if field.type in (_TYPE_STRING, _TYPE_MESSAGE)
        and field.full_name not in _PARSE_PATH_DECLARED_BEFORE
    )
    assert offenders == []


@pytest.mark.parametrize(
    ("message_name", "field_name"),
    [(m, f) for m, fields in _NEW_BYTES_FIELDS.items() for f in fields],
)
@pytest.mark.parametrize("garbage", _GARBAGE)
def test_garbage_in_new_fields_does_not_fail_the_parse(
    message_name: str, field_name: str, garbage: bytes
) -> None:
    module = Common_pb2 if message_name == "SemanticLocation" else DeviceUpdate_pb2
    message_cls = getattr(module, message_name)
    parsed = message_cls.FromString(
        _message_with_field(message_cls, field_name, garbage)
    )
    value = getattr(parsed, field_name)
    assert garbage == (value if isinstance(value, bytes) else value[0])


def test_garbage_capabilities_survive_the_whole_device_list() -> None:
    """The whole list parses, and a guarded reader gets the raw bytes."""
    registration = _length_delimited(11, _GARBAGE[0]) + _length_delimited(
        25, _GARBAGE[1]
    )
    information = _length_delimited(1, registration)
    metadata = _length_delimited(4, information)
    parsed = DeviceUpdate_pb2.DevicesList.FromString(_length_delimited(2, metadata))
    device = parsed.deviceMetadata[0].information.deviceRegistration
    assert device.capabilities == _GARBAGE[0]
    assert device.ringKey == _GARBAGE[1]
    with pytest.raises(DecodeError):
        DeviceUpdate_pb2.DeviceCapabilities.FromString(device.capabilities)


def test_declared_message_would_fail_on_the_same_bytes() -> None:
    """Red probe of the rule: this is what `bytes` protects the list from."""
    wire = _length_delimited(
        DeviceUpdate_pb2.DeviceRegistration.DESCRIPTOR.fields_by_name[
            "deviceTypeInformation"
        ].number,
        _GARBAGE[1],
    )
    with pytest.raises(DecodeError):
        DeviceUpdate_pb2.DeviceRegistration.FromString(wire)


def test_measured_component_detail_values_are_readable() -> None:
    """`#2.#15` carried 3, 1, 2 on the measured device."""
    details = [
        DeviceUpdate_pb2.DeviceComponentDetail(component=value, detail=b"\xa5" * 4)
        for value in (3, 1, 2)
    ]
    wire = DeviceUpdate_pb2.DeviceRegistration(
        deviceTypeInformation=DeviceUpdate_pb2.DeviceTypeInformation(
            componentDetails=[item.SerializeToString() for item in details]
        ),
        ringKey=b"\xa5" * 8,
    ).SerializeToString()
    parsed = DeviceUpdate_pb2.DeviceRegistration.FromString(wire)
    assert [
        DeviceUpdate_pb2.DeviceComponentDetail.FromString(item).component
        for item in parsed.deviceTypeInformation.componentDetails
    ] == [3, 1, 2]
    assert parsed.ringKey == b"\xa5" * 8


def test_unused_spot_messages_round_trip() -> None:
    """The kept wire documentation is usable, for example the EID list."""
    message = DeviceUpdate_pb2.ListEidsForBleDevicesResponse(
        deviceEids=[
            DeviceUpdate_pb2.ListEidsForBleDevicesResponse.DevicePublicKeyIds(
                rotationPeriod=1024,
                serverList=DeviceUpdate_pb2.PublicKeyIdList(
                    publicKeyIdInfo=[
                        DeviceUpdate_pb2.PublicKeyIdList.PublicKeyIdInfo(
                            trackableComponent=255
                        )
                    ]
                ),
            )
        ]
    )
    parsed = DeviceUpdate_pb2.ListEidsForBleDevicesResponse.FromString(
        message.SerializeToString()
    )
    entry = parsed.deviceEids[0]
    assert entry.rotationPeriod == 1024
    assert entry.serverList.publicKeyIdInfo[0].trackableComponent == 255


# --- Redaction of key material (AP4) ------------------------------------------

_SENTINEL = bytes.fromhex("5a5a5a5a5a5a5a5a")
_SENTINEL_HEX = _SENTINEL.hex()

# Field names that read like secrets but are not raw key material.
_NOT_SECRET_NAMES = frozenset(
    {
        # Blobs already encrypted for the owner, shown by this dev tool before.
        "encryptedAccountKey",
        "encryptedIdentityKey",
        "encryptedOwnerKey",
        "encryptedSha256AccountKeyPublicAddress",
        "publicKeyRandom",
        # Public keys.
        "ownerPublicKey",
        "publicKey",
        # Counters, flags, names and identifiers.
        "cookieName",
        "domainKeyVersion",
        "encryptedWithSharedSecret",
        "firstSecretsCreationDate",
        "hasOwnerKeyVersion",
        "keyIdentifier",
        "keyRotationNeeded",
        "ownerKeyVersion",
        "publicKeyId",
        # No personal data of their own.
        "thisAccount",
        # Always 1 on the phone's location answer (2026-11-14 and 2026-11-15).
        "phoneLocationEnvelopeField3",
        # Empty action messages of `ExecuteActionType` on phones (2026-11-10):
        # the field number names the action, there is no content to hide.
        "phoneActionField1",
        "phoneActionField2",
        # Holds `ExecuteActionPhoneLocate`, whose key field is listed as secret.
        "phoneActionField4",
        "phoneActionField5",
        "phoneActionField6",
        "phoneActionField7",
        "phoneActionField13",
        "phoneActionField14",
        # Containers: their leaves are checked one by one.
        "accessInformation",
        # `ExecuteActionScope.phone`: its only field `phoneInformationField1` is secret.
        "phone",
        "phoneIdentifierInformation",
        "cookies",
        "e2eePublicKeyRegistration",
        "ecdsaPublicKeys",
        "eciesAeadHkdfPublicKeys",
        "encryptedOwnerKeyAndMetadata",
        "encryptedUserSecrets",
        "keyInformation",
        "keys",
        "publicKeyIdInfo",
        "publicKeyIdList",
        "rotatedUserSecrets",
        "webloginCookies",
    }
)


_SUSPECT_NAME_PARTS = (
    "account",
    "contact",
    "cookie",
    "email",
    "imei",
    "key",
    "phone",
    "secret",
    "token",
)


def _all_field_names() -> set[str]:
    names: set[str] = set()

    def walk(message: Descriptor) -> None:
        names.update(field.name for field in message.fields)
        for nested in message.nested_types:
            walk(nested)

    for module in (Common_pb2, DeviceUpdate_pb2, LocationReportsUpload_pb2):
        for message in module.DESCRIPTOR.message_types_by_name.values():
            walk(message)
    return names


def test_every_secret_looking_field_is_redacted_or_explained() -> None:
    suspects = {
        name
        for name in _all_field_names()
        if any(part in name.lower() for part in _SUSPECT_NAME_PARTS)
    }
    assert suspects - decoder._SECRET_PROTO_FIELDS - _NOT_SECRET_NAMES == set()


def test_secret_names_on_message_fields_are_explained() -> None:
    """A set entry does not hide a message, so each such pair needs a reason."""
    found: set[str] = set()

    def walk(message: Descriptor) -> None:
        for field in message.fields:
            if (
                field.type == _TYPE_MESSAGE
                and field.name in decoder._SECRET_PROTO_FIELDS
            ):
                found.add(field.full_name)
        for nested in message.nested_types:
            walk(nested)

    for module in (Common_pb2, DeviceUpdate_pb2, LocationReportsUpload_pb2):
        for message in module.DESCRIPTOR.message_types_by_name.values():
            walk(message)
    assert found == {
        # Holds the canonical ids, which developer output has always shown.
        "IdentitfierInformation.phoneInformation",
        # Its fields are listed one by one, see the next test.
        "DeviceDescription.contactInfo",
    }


def test_contact_info_message_shows_no_personal_data() -> None:
    description = DeviceUpdate_pb2.DeviceDescription(
        contactInfo=DeviceUpdate_pb2.DeviceDescription.ContactInfo(
            phoneNumber="+49 1", infoMessage="call me", email="a@example.com"
        )
    )
    text = decoder.custom_message_formatter(description, "", False)
    for value in ("+49 1", "call me", "a@example.com"):
        assert value not in text
    redacted = decoder._redacted_copy(description)
    assert redacted.contactInfo.ByteSize() == 0


def test_push_token_is_hidden() -> None:
    update = DeviceUpdate_pb2.DeviceUpdate()
    update.fcmMetadata.gcmRegistrationId.id = "push-token"
    update.fcmMetadata.requestUuid = "uuid-1"
    text = decoder.custom_message_formatter(update.fcmMetadata, "", False)
    assert "push-token" not in text
    assert "gcmRegistrationId: <redacted>" in text
    assert "uuid-1" in text
    redacted = decoder._redacted_copy(update)
    assert not redacted.fcmMetadata.HasField("gcmRegistrationId")
    assert redacted.fcmMetadata.requestUuid == "uuid-1"


def test_secret_set_names_only_existing_fields() -> None:
    assert decoder._SECRET_PROTO_FIELDS - _all_field_names() == set()


def _registration_with_secrets() -> DeviceUpdate_pb2.DeviceRegistration:
    return DeviceUpdate_pb2.DeviceRegistration(
        canonicId=b"\x11\x22",
        ringKey=_SENTINEL,
        recoveryKey=_SENTINEL,
        unwantedTrackingKey=_SENTINEL,
        keyRotationInformation=_SENTINEL,
        encryptedUserSecrets=DeviceUpdate_pb2.EncryptedUserSecrets(
            sharingKeys=_SENTINEL, encryptedIdentityKey=b"\x33\x44"
        ),
    )


def _device_list_with_secrets() -> DeviceUpdate_pb2.DevicesList:
    device_list = DeviceUpdate_pb2.DevicesList()
    device = device_list.deviceMetadata.add()
    device.information.deviceRegistration.CopyFrom(_registration_with_secrets())
    device.information.accessInformation.add(sharingKeys=_SENTINEL)
    device.phoneInformation = _SENTINEL
    return device_list


def test_formatter_redacts_secrets_and_keeps_the_rest() -> None:
    text = decoder.custom_message_formatter(_registration_with_secrets(), "", False)
    assert _SENTINEL_HEX not in text
    assert "ringKey: <redacted len=8>" in text
    assert 'canonicId: "1122"' in text
    assert 'encryptedIdentityKey: "3344"' in text


def test_formatter_redacts_a_secret_string() -> None:
    cookie = DeviceUpdate_pb2.WebloginAuthResponse.WebloginCookies.Cookie(
        cookieName="SID", cookieValue="s3cr3t-cookie"
    )
    text = decoder.custom_message_formatter(cookie, "", False)
    assert "s3cr3t-cookie" not in text
    assert "cookieValue: <redacted len=13>" in text
    assert "cookieName: SID" in text


@pytest.mark.parametrize("force_type_error", [False, True])
@pytest.mark.parametrize(
    ("printer", "parser", "build"),
    [
        (
            decoder.print_device_list_protobuf,
            "parse_device_list_protobuf",
            _device_list_with_secrets,
        ),
        (
            decoder.print_device_update_protobuf,
            "parse_device_update_protobuf",
            lambda: DeviceUpdate_pb2.DeviceUpdate(
                deviceMetadata=_device_list_with_secrets().deviceMetadata[0]
            ),
        ),
    ],
)
def test_print_helpers_never_show_secrets(  # noqa: PLR0913
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    force_type_error: bool,
    printer: Callable[[str], None],
    parser: str,
    build: Callable[[], Message],
) -> None:
    monkeypatch.setattr(decoder, parser, lambda _hex: build())
    if force_type_error:
        real = decoder._get_text_format()

        class _OldTextFormat:
            @staticmethod
            def MessageToString(message: Message, **kwargs: object) -> str:  # noqa: N802
                if kwargs:
                    raise TypeError("message_formatter not supported")
                return str(real.MessageToString(message))

        monkeypatch.setattr(decoder, "_get_text_format", lambda: _OldTextFormat)
    printer("00")
    out = capsys.readouterr().out
    assert "5a5a" not in out
    assert "ZZZZ" not in out  # 0x5A as text format would print it
    assert "1122" in out or "\\021" in out  # the non-secret neighbour stays


def test_location_report_printer_keeps_printing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """No field of this message is secret; it only has to keep printing."""
    message = LocationReportsUpload_pb2.LocationReportsUpload(random1=7)
    monkeypatch.setattr(
        decoder, "parse_location_report_upload_protobuf", lambda _hex: message
    )
    decoder.print_location_report_upload_protobuf("00")
    assert "random1: 7" in capsys.readouterr().out


def test_formatter_prints_every_value_of_a_repeated_bytes_field() -> None:
    metadata = DeviceUpdate_pb2.DeviceMetadata(supportedActions=[b"\x08\x01", b"\x10"])
    text = decoder.custom_message_formatter(metadata, "", False)
    assert 'supportedActions: "0801"' in text
    assert 'supportedActions: "10"' in text


def test_formatter_redacts_personal_data_in_type_information() -> None:
    information = DeviceUpdate_pb2.DeviceTypeInformation(contactInfo=_SENTINEL)
    text = decoder.custom_message_formatter(information, "", False)
    assert _SENTINEL_HEX not in text
    assert "contactInfo: <redacted len=8>" in text


def test_identifier_phone_information_stays_visible() -> None:
    """Same field name as the secret bytes field, but a message with the ids."""
    metadata = DeviceUpdate_pb2.DeviceMetadata()
    metadata.identifierInformation.phoneInformation.canonicIds.canonicId.add(id="cid-1")
    assert "cid-1" in decoder.custom_message_formatter(metadata, "", False)
    redacted = decoder._redacted_copy(metadata)
    identifier = redacted.identifierInformation
    assert identifier.phoneInformation.canonicIds.canonicId[0].id == "cid-1"


def test_redacted_copy_leaves_the_original_alone() -> None:
    original = _device_list_with_secrets()
    redacted = decoder._redacted_copy(original)
    assert (
        original.deviceMetadata[0].information.deviceRegistration.ringKey == _SENTINEL
    )
    assert not redacted.deviceMetadata[0].information.deviceRegistration.ringKey
    assert not redacted.deviceMetadata[0].information.accessInformation[0].sharingKeys
    assert not redacted.deviceMetadata[0].phoneInformation


def test_device_rows_and_debug_log_never_carry_secrets(
    caplog: pytest.LogCaptureFixture,
) -> None:
    device_list = _device_list_with_secrets()
    device = device_list.deviceMetadata[0]
    device.identifierInformation.canonicIds.canonicId.add(id="cid-1")
    with caplog.at_level(logging.DEBUG):
        rows = decoder.get_devices_with_location(device_list)
    assert len(rows) == 1
    assert _SENTINEL_HEX not in repr(rows)
    assert repr(_SENTINEL)[2:-1] not in repr(rows)
    assert _SENTINEL_HEX not in caplog.text
    assert "ZZZZ" not in caplog.text


# --- Guarded reader for the component count (AP5) -----------------------------


def _capabilities(trackable: int) -> bytes:
    return DeviceUpdate_pb2.DeviceCapabilities(
        trackableComponents=trackable
    ).SerializeToString()


def test_trackable_components_reads_the_value() -> None:
    registration = DeviceUpdate_pb2.DeviceRegistration(capabilities=_capabilities(3))
    assert decoder.trackable_components_of(registration) == 3


@pytest.mark.parametrize(
    "raw",
    [b"", *_GARBAGE, _capabilities(0), _capabilities(-1)],
    ids=["empty", "utf8", "truncated", "zero", "negative"],
)
def test_trackable_components_rejects_bad_values_without_logging(
    raw: bytes, caplog: pytest.LogCaptureFixture
) -> None:
    registration = DeviceUpdate_pb2.DeviceRegistration(capabilities=raw)
    with caplog.at_level(logging.DEBUG):
        assert decoder.trackable_components_of(registration) is None
    assert caplog.text == ""


@pytest.mark.parametrize(
    "stand_in",
    [SimpleNamespace(), SimpleNamespace(capabilities="text"), None],
    ids=["no-field", "not-bytes", "none"],
)
def test_trackable_components_accepts_test_doubles(stand_in: object) -> None:
    assert decoder.trackable_components_of(stand_in) is None


def test_device_row_carries_trackable_components() -> None:
    device_list = DeviceUpdate_pb2.DevicesList()
    device = device_list.deviceMetadata.add()
    device.identifierInformation.canonicIds.canonicId.add(id="cid-1")
    device.information.deviceRegistration.capabilities = _capabilities(3)
    device.information.deviceRegistration.pairDate = 1_700_000_000
    rows = decoder.get_devices_with_location(device_list)
    assert rows[0]["trackable_components"] == 3


def test_device_row_without_capabilities_has_none() -> None:
    device_list = DeviceUpdate_pb2.DevicesList()
    device = device_list.deviceMetadata.add()
    device.identifierInformation.canonicIds.canonicId.add(id="cid-1")
    rows = decoder.get_devices_with_location(device_list)
    assert rows[0]["trackable_components"] is None


def test_device_row_survives_garbage_capabilities() -> None:
    device_list = DeviceUpdate_pb2.DevicesList()
    device = device_list.deviceMetadata.add()
    device.identifierInformation.canonicIds.canonicId.add(id="cid-1")
    device.information.deviceRegistration.capabilities = _GARBAGE[1]
    rows = decoder.get_devices_with_location(device_list)
    assert rows[0]["trackable_components"] is None


# --- Fields observed on 2026-11-10 ------------------------------------------
#
# Expected values come from the live wire types measured on 2026-11-10, not from
# the schema: varint fields carried small numbers, length-delimited fields text,
# a nested message or the `Time` shape `{#1 varint, #2 varint}`. The payloads
# below are synthetic and carry no identifier.

_PROTO_PATH = Path(DeviceUpdate_pb2.__file__).with_name("DeviceUpdate.proto")
_FMDN_DOC = Path(__file__).resolve().parents[1] / "docs" / "FMDN.md"
_PHONE_ACTION_NUMBERS = (1, 2, 4, 5, 6, 7, 13, 14)


def _varint(value: int) -> bytes:
    out = bytearray()
    while value > 0x7F:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _varint_field(number: int, value: int) -> bytes:
    return _varint(number << 3) + _varint(value)


def _len_field(number: int, payload: bytes) -> bytes:
    return _varint(number << 3 | 2) + _varint(len(payload)) + payload


_TIME_SHAPE = _varint_field(1, 1_700_000_000) + _varint_field(2, 5)
_NESTED_SHAPE = _len_field(19, _varint_field(3, 1))

# (message, field number, wire bytes, declared field, expected value)
_OBSERVED: tuple[tuple[str, int, bytes, str, object], ...] = (
    ("DeviceMetadata", 8, _varint_field(8, 7), "metadataField8", 7),
    (
        "DeviceMetadata",
        10,
        _len_field(10, _NESTED_SHAPE),
        "fastPairInformation",
        _NESTED_SHAPE,
    ),
    (
        "DeviceMetadata",
        11,
        _len_field(11, b"synthetic-text"),
        "metadataField11",
        b"synthetic-text",
    ),
    ("DeviceMetadata", 12, _len_field(12, _TIME_SHAPE), "fetchTime", _TIME_SHAPE),
    ("DeviceMetadata", 13, _len_field(13, b"t" * 32), "metadataField13", b"t" * 32),
    (
        "DeviceRegistration",
        15,
        _len_field(15, b"u" * 36),
        "registrationField15",
        b"u" * 36,
    ),
    ("DeviceRegistration", 22, _varint_field(22, 1), "registrationField22", 1),
    (
        "DeviceRegistration",
        38,
        _len_field(38, b"v" * 7),
        "registrationField38",
        b"v" * 7,
    ),
    (
        "DeviceRegistration",
        40,
        _len_field(40, _TIME_SHAPE),
        "registrationField40",
        _TIME_SHAPE,
    ),
    ("DeviceTypeInformation", 14, _varint_field(14, 11), "typeInformationField14", 11),
    (
        "IdentitfierInformation",
        5,
        _len_field(5, _NESTED_SHAPE),
        "fastPairInformation",
        _NESTED_SHAPE,
    ),
    ("LocationsAndTimestampsWrapper", 5, _varint_field(5, 2), "reportsField5", 2),
    (
        "RecentLocationAndNetworkLocations",
        8,
        b"".join(_varint_field(8, v) for v in (1, 2, 3)),
        "recentField8",
        [1, 2, 3],
    ),
    (
        "RecentLocationAndNetworkLocations",
        11,
        b"".join(_varint_field(11, v) for v in (3, 3, 3)),
        "recentField11",
        [3, 3, 3],
    ),
    (
        "GetEidInfoForE2eeDevicesResponse",
        3,
        _len_field(3, b"\x01"),
        "eidResponseField3",
        b"\x01",
    ),
    (
        "GetEidInfoForE2eeDevicesResponse",
        5,
        _len_field(5, b"\x02" * 4),
        "eidResponseField5",
        b"\x02" * 4,
    ),
    ("RecentLocationAndNetworkLocations", 7, _varint_field(7, 4), "recentField7", 4),
    (
        "PhoneInformation",
        1,
        _varint_field(1, 2**40 + 7),
        "phoneInformationField1",
        2**40 + 7,
    ),
    (
        "DeviceMetadata.PhoneInformation",
        2,
        _len_field(2, _TIME_SHAPE),
        "firstRegistrationDate",
        _TIME_SHAPE,
    ),
    (
        "DeviceMetadata.PhoneInformation",
        7,
        _len_field(7, b"350000000000017"),
        "imei",
        b"350000000000017",
    ),
    (
        "DeviceMetadata.PhoneInformation",
        10,
        _len_field(10, _TIME_SHAPE),
        "phoneInformationField10",
        _TIME_SHAPE,
    ),
    (
        "DeviceMetadata.PhoneInformation",
        20,
        _varint_field(20, 3),
        "phoneInformationField20",
        3,
    ),
    (
        "DeviceMetadata.PhoneInformation",
        21,
        _varint_field(21, 4),
        "phoneInformationField21",
        4,
    ),
    (
        "DeviceMetadata.PhoneInformation",
        23,
        _len_field(23, b"0123456789abcdef" * 2),
        "phoneInformationField23",
        b"0123456789abcdef" * 2,
    ),
    # Answer to phone action 4 (2026-11-14 and 2026-11-15, n=1 phone).
    (
        "DeviceMetadata.PhoneInformation",
        30,
        _len_field(30, _len_field(1, b'"example-net"') + _varint_field(2, 3)),
        "wifiInformation",
        _len_field(1, b'"example-net"') + _varint_field(2, 3),
    ),
    (
        "DeviceMetadata.PhoneInformation",
        31,
        _len_field(31, _len_field(1, b"SIM-A") + _varint_field(2, 1)),
        "simInformation",
        _len_field(1, b"SIM-A") + _varint_field(2, 1),
    ),
    (
        "DeviceMetadata.PhoneInformation",
        32,
        _len_field(32, _varint_field(1, 73)),
        "batteryInformation",
        _varint_field(1, 73),
    ),
    (
        "DeviceMetadata.PhoneInformation",
        36,
        _len_field(36, _NESTED_SHAPE),
        "phoneInformationField36",
        _NESTED_SHAPE,
    ),
    (
        "PhoneWifiInformation",
        1,
        _len_field(1, b'"example-net"'),
        "ssid",
        b'"example-net"',
    ),
    ("PhoneWifiInformation", 2, _varint_field(2, 4), "phoneWifiInformationField2", 4),
    ("PhoneSimInformation", 1, _len_field(1, b"SIM-A"), "simDisplayName", b"SIM-A"),
    ("PhoneSimInformation", 2, _varint_field(2, 2), "phoneSimInformationField2", 2),
    ("PhoneBatteryInformation", 1, _varint_field(1, 77), "batteryLevel", 77),
    ("PhoneLocationEnvelope", 2, _len_field(2, b"c" * 20), "encrypted", b"c" * 20),
    ("PhoneLocationEnvelope", 3, _varint_field(3, 1), "phoneLocationEnvelopeField3", 1),
    ("PhoneLocationEnvelope", 4, _len_field(4, _TIME_SHAPE), "time", _TIME_SHAPE),
    ("PhoneLocationCipher", 1, _len_field(1, b"x" * 32), "ciphertext", b"x" * 32),
    ("PhoneLocationCipher", 2, _len_field(2, b"y" * 16), "iv", b"y" * 16),
    (
        "ExecuteActionPhoneLocate",
        1,
        _len_field(1, b"k" * 16),
        "phoneLocateField1",
        b"k" * 16,
    ),
)


def _message_class(dotted_name: str) -> type[Message]:
    """Resolve ``Outer.Inner`` in ``DeviceUpdate_pb2`` (nested messages)."""
    resolved: type[Message] = functools.reduce(
        getattr, dotted_name.split("."), DeviceUpdate_pb2
    )
    return resolved


@pytest.mark.parametrize(
    ("message_name", "number", "wire", "field_name", "expected"),
    _OBSERVED,
    ids=[f"{row[0]}.{row[1]}" for row in _OBSERVED],
)
def test_observed_fields_parse_with_live_wire_types(
    message_name: str, number: int, wire: bytes, field_name: str, expected: object
) -> None:
    message_cls = _message_class(message_name)
    parsed = message_cls.FromString(wire)
    assert message_cls.DESCRIPTOR.fields_by_name[field_name].number == number
    value = getattr(parsed, field_name)
    assert (list(value) if isinstance(expected, list) else value) == expected


@pytest.mark.parametrize(
    ("message_name", "number", "wire", "field_name", "expected"),
    _OBSERVED,
    ids=[f"{row[0]}.{row[1]}" for row in _OBSERVED],
)
def test_observed_fields_leave_no_unknown_field(
    message_name: str, number: int, wire: bytes, field_name: str, expected: object
) -> None:
    del field_name, expected
    parsed = _message_class(message_name).FromString(wire)
    assert [f.field_number for f in UnknownFieldSet(parsed)] == [], number


def _supported_action_wire(action_number: int, flag: int) -> bytes:
    return _len_field(1, _len_field(action_number, b"")) + _varint_field(2, flag)


@pytest.mark.parametrize(
    ("action_number", "field_name"),
    [(30, "locateTracker"), (31, "startSound"), (32, "stopSound")]
    + [(n, f"phoneActionField{n}") for n in _PHONE_ACTION_NUMBERS],
)
def test_supported_actions_form_matches_the_wire(
    action_number: int, field_name: str
) -> None:
    """The action is the set field number inside `type`; `#2` carried 1 and 2."""
    wire = _supported_action_wire(action_number, 2)
    parsed = DeviceUpdate_pb2.DeviceMetadata.SupportedActions.FromString(wire)
    assert parsed.type.HasField(field_name)
    assert parsed.supportedActionsField2 == 2
    assert list(UnknownFieldSet(parsed)) == []
    assert list(UnknownFieldSet(parsed.type)) == []
    assert parsed.SerializeToString() == wire


def test_component_detail_carries_component_information() -> None:
    """`detail` has the shape of `DeviceComponentInformation` (measured)."""
    detail = _len_field(1, b"https://example.invalid/x.png") + _varint_field(2, 1)
    info = DeviceUpdate_pb2.DeviceComponentInformation.FromString(detail)
    assert info.imageUrl == "https://example.invalid/x.png"
    assert info.deviceComponent == 1
    assert list(UnknownFieldSet(info)) == []
    lines = [
        line
        for line in _PROTO_PATH.read_text(encoding="utf-8").splitlines()
        if line.strip().startswith("bytes detail = 2;")
    ]
    assert len(lines) == 1
    assert "form: DeviceComponentInformation" in lines[0]


@pytest.mark.parametrize(
    "field_name",
    [
        "fastPairInformation",
        "metadataField11",
        "metadataField13",
        "registrationField15",
        "registrationField38",
        "eidResponseField3",
        "eidResponseField5",
        "phoneInformationField1",
        "firstRegistrationDate",
        "imei",
        "phoneInformationField10",
        "phoneInformationField20",
        "phoneInformationField21",
        "phoneInformationField23",
    ],
)
def test_observed_text_fields_are_redacted(field_name: str) -> None:
    """Text, identifier-like and blob fields of unknown meaning stay hidden."""
    assert field_name in decoder._SECRET_PROTO_FIELDS


# The only field observed to carry a battery level: the phone record's field 32
# (2026-11-15, n=1 phone, six measurements against the level the phone showed).
_BATTERY_LINES = (
    "bytes batteryInformation = 32;",
    "message PhoneBatteryInformation {",
    "uint64 batteryLevel = 1;",
)


def test_no_battery_wording_in_schema() -> None:
    """Battery wording only on the phone's measured field 32, never on trackers.

    `recentField11` does not follow the charge state shown in the app (three
    measurements on trackers), so no tracker field may read like a battery level.
    """
    lines = [
        line.strip()
        for line in _PROTO_PATH.read_text(encoding="utf-8").splitlines()
        if "batter" in line.lower()
    ]
    assert len(lines) == len(_BATTERY_LINES)
    for line, start in zip(lines, _BATTERY_LINES, strict=True):
        assert line.startswith(start), line
    recent = DeviceUpdate_pb2.RecentLocationAndNetworkLocations.DESCRIPTOR
    assert "recentField11" in recent.fields_by_name


def test_form_comments_are_qualified() -> None:
    """`form:` names are qualified, so the form table can be checked against them."""
    proto = _PROTO_PATH.read_text(encoding="utf-8")
    assert re.search(r"form: SupportedActions\b", proto) is None
    rows = [
        line
        for line in _FMDN_DOC.read_text(encoding="utf-8").splitlines()
        if "`supportedActions` (2)" in line
    ]
    assert len(rows) == 1
    assert "`DeviceMetadata.SupportedActions`" in rows[0]
    detail_lines = [
        line for line in proto.splitlines() if "componentDetails = 15;" in line
    ]
    assert len(detail_lines) == 1
    assert "form: DeviceComponentDetail" in detail_lines[0]


def test_fmdn_s8_5_lists_every_neutral_field() -> None:
    """Every field declared under a neutral name has a row in FMDN S8.5, and no other."""
    declared = set(
        re.findall(
            r"\b([a-z][A-Za-z]*Field[0-9]+) = ",
            _PROTO_PATH.read_text(encoding="utf-8"),
        )
    )
    section = re.search(
        r"^### S8\.5 .*?(?=^### |^---$)",
        _FMDN_DOC.read_text(encoding="utf-8"),
        flags=re.MULTILINE | re.DOTALL,
    )
    assert section is not None
    listed = set(
        re.findall(
            r"^\| `[A-Za-z0-9.]*\.([a-z][A-Za-z]*Field[0-9]+)`",
            section.group(0),
            flags=re.MULTILINE,
        )
    )
    assert declared
    assert listed == declared


# --------------------------------------------------------------------------
# Phone record and Fast Pair identifier (observed 2026-11-12)
# --------------------------------------------------------------------------

_PHONE_IMEI = b"350000000000017"  # synthetic, 15 ASCII digits as on the wire
_PHONE_REGISTRATION_SECONDS = 1_234_567_891
_PHONE_FIELD23 = b"5e" * 16
_PHONE_FIELD1 = 2**61 + 12_345
_PHONE_SECRETS = (
    "firstRegistrationDate",
    "imei",
    "phoneInformationField10",
    "phoneInformationField20",
    "phoneInformationField21",
    "phoneInformationField23",
)


def _phone_record() -> DeviceUpdate_pb2.DeviceMetadata.PhoneInformation:
    return DeviceUpdate_pb2.DeviceMetadata.PhoneInformation(
        firstRegistrationDate=_varint_field(1, _PHONE_REGISTRATION_SECONDS),
        modelNumber="SM-TEST",
        imei=_PHONE_IMEI,
        phoneInformationField10=_TIME_SHAPE,
        phoneInformationField20=987_654_321,
        phoneInformationField21=123_456_789,
        phoneInformationField23=_PHONE_FIELD23,
    )


def test_t_p1_phone_record_values_never_reach_developer_output() -> None:
    """T-P1: every field of the phone record shows its length only."""
    record = _phone_record()
    text = decoder.custom_message_formatter(record, "", False)
    for name in _PHONE_SECRETS:
        assert f"{name}: <redacted len=" in text
    leaks = (
        _PHONE_IMEI.decode(),
        _PHONE_IMEI.hex(),
        str(_PHONE_REGISTRATION_SECONDS),
        _varint_field(1, _PHONE_REGISTRATION_SECONDS).hex(),
        "987654321",
        "123456789",
        _PHONE_FIELD23.decode(),
        _PHONE_FIELD23.hex(),
    )
    for value in leaks:
        assert value not in text
    assert "SM-TEST" in text

    redacted = decoder._redacted_copy(record)
    for name in _PHONE_SECRETS:
        assert not getattr(redacted, name), name
    assert redacted.modelNumber == "SM-TEST"

    identifier = DeviceUpdate_pb2.PhoneInformation(phoneInformationField1=_PHONE_FIELD1)
    identifier_text = decoder.custom_message_formatter(identifier, "", False)
    assert "phoneInformationField1: <redacted len=1>" in identifier_text
    assert str(_PHONE_FIELD1) not in identifier_text
    assert format(_PHONE_FIELD1, "x") not in identifier_text

    device = DeviceUpdate_pb2.DeviceMetadata(
        phoneInformation=record.SerializeToString()
    )
    device_text = decoder.custom_message_formatter(device, "", False)
    assert "phoneInformation: <redacted len=" in device_text
    assert _PHONE_IMEI.hex() not in device_text


def test_t_p3_fastpair_identifier_type() -> None:
    """T-P3: type 5 has a name, the same number as Spot's FASTPAIR_DEVICE."""
    assert DeviceUpdate_pb2.IDENTIFIER_FASTPAIR == 5 == DeviceUpdate_pb2.FASTPAIR_DEVICE
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.identifierInformation.type = DeviceUpdate_pb2.IDENTIFIER_FASTPAIR
    assert decoder._identifier_structure(device)[0] == "IDENTIFIER_FASTPAIR"


def test_fast_pair_identifier_reads_fast_pair_canonic_ids() -> None:
    """Type 5 reads its canonical ID from field 5; field 3 is the fallback."""
    device_list = DeviceUpdate_pb2.DevicesList()
    only_field5 = device_list.deviceMetadata.add(userDefinedDeviceName="buds")
    only_field5.identifierInformation.type = DeviceUpdate_pb2.IDENTIFIER_FASTPAIR
    only_field5.identifierInformation.fastPairInformation = _len_field(
        2, _len_field(1, _len_field(1, b"cid-in-field-5"))
    )
    assert decoder.get_canonic_ids(device_list) == [("buds", "cid-in-field-5")]
    del device_list.deviceMetadata[0]

    with_field3 = device_list.deviceMetadata.add(userDefinedDeviceName="buds-3")
    with_field3.identifierInformation.type = DeviceUpdate_pb2.IDENTIFIER_FASTPAIR
    with_field3.identifierInformation.canonicIds.canonicId.add(id="cid-3")
    assert decoder.get_canonic_ids(device_list) == [("buds-3", "cid-3")]


# --------------------------------------------------------------------------
# Fast Pair blocks: identifier field 5 and metadata field 10 (observed 2026-11-12)
# --------------------------------------------------------------------------

# (message, field number, qualified form named in the field comment)
_FAST_PAIR_FORMS = (
    ("DeviceMetadata", 10, "DeviceMetadata.FastPairInformation"),
    ("IdentitfierInformation", 5, "FastPairInformation"),
)


def _form_descriptor(form: str) -> Descriptor | None:
    """Resolve a qualified ``form:`` name of ``DeviceUpdate.proto``."""
    head, *rest = form.split(".")
    descriptor = DeviceUpdate_pb2.DESCRIPTOR.message_types_by_name.get(head)
    for part in rest:
        if descriptor is None:
            return None
        descriptor = descriptor.nested_types_by_name.get(part)
    return descriptor


def _declared_form(field_name: str, number: int) -> str | None:
    """Return the ``form:`` name in the comment of one declared field."""
    lines = [
        line
        for line in _PROTO_PATH.read_text(encoding="utf-8").splitlines()
        if line.strip().startswith(f"bytes {field_name} = {number};")
    ]
    assert len(lines) == 1, lines
    match = re.search(r"\bform: ([A-Za-z_][A-Za-z0-9_.]*)", lines[0])
    return match.group(1).rstrip(".") if match else None


def _fast_pair_device() -> Message:
    device_list = DeviceUpdate_pb2.DevicesList.FromString(
        fastpair_wire.devices_list(fastpair_wire.fast_pair_entry())
    )
    assert len(device_list.deviceMetadata) == 1
    return device_list.deviceMetadata[0]


def test_fast_pair_fields_are_bytes_with_qualified_form() -> None:
    """Both Fast Pair blocks are `bytes` on the parse path and name a form that fits."""
    for message, number, form in _FAST_PAIR_FORMS:
        descriptor = getattr(DeviceUpdate_pb2, message).DESCRIPTOR
        assert "fastPairInformation" in descriptor.fields_by_name, message
        field = descriptor.fields_by_name["fastPairInformation"]
        assert field.number == number
        assert field.type == _TYPE_BYTES
        assert _declared_form("fastPairInformation", number) == form
        assert _form_descriptor(form) is not None, form

    device = _fast_pair_device()
    identifier_form = getattr(DeviceUpdate_pb2, "FastPairInformation", None)
    metadata_form = getattr(
        DeviceUpdate_pb2.DeviceMetadata, "FastPairInformation", None
    )
    assert identifier_form is not None
    assert metadata_form is not None
    identifier = identifier_form.FromString(
        device.identifierInformation.fastPairInformation
    )
    assert [item.id for item in identifier.canonicIds.canonicId] == [
        fastpair_wire.FAST_PAIR_ID
    ]
    assert list(UnknownFieldSet(identifier)) == []
    metadata = metadata_form.FromString(device.fastPairInformation)
    registration = metadata.information.deviceRegistration
    assert (
        registration.encryptedUserSecrets.encryptedIdentityKey
        == fastpair_wire.FAST_PAIR_KEY
    )
    assert not metadata.information.HasField("locationInformation")
    assert list(UnknownFieldSet(metadata)) == []


def test_developer_output_withholds_fast_pair_blocks() -> None:
    """Neither the ID at 1.5.2.1.1 nor the key at 10.11.1.19 reaches developer output."""
    device = _fast_pair_device()
    key = fastpair_wire.FAST_PAIR_KEY
    leaks = (
        fastpair_wire.FAST_PAIR_ID,
        key.decode(),
        key.hex(),
        base64.b64encode(key).decode(),
        base64.urlsafe_b64encode(key).decode(),
    )
    text = decoder.custom_message_formatter(device, "", False)
    assert fastpair_wire.FAST_PAIR_NAME in text
    for value in leaks:
        assert value not in text

    redacted = decoder._redacted_copy(device).SerializeToString()
    assert fastpair_wire.FAST_PAIR_ID.encode() not in redacted
    assert key not in redacted


def test_schema_comment_names_the_unobserved_location() -> None:
    """The form of metadata field 10 says that no location was observed at 10.11.2."""
    lines = _PROTO_PATH.read_text(encoding="utf-8").splitlines()
    starts = [
        index
        for index, line in enumerate(lines[:-1])
        if line.strip() == "message FastPairInformation {"
        and lines[index + 1].strip() == "DeviceInformation information = 11;"
    ]
    assert len(starts) == 1
    comment: list[str] = []
    index = starts[0] - 1
    while index >= 0 and lines[index].strip().startswith("//"):
        comment.insert(0, lines[index].strip().removeprefix("//").strip())
        index -= 1
    text = " ".join(comment)
    assert "10.11.2 (location) was not observed" in text
    assert "a copy of the device entry" not in "\n".join(lines)


# --------------------------------------------------------------------------
# Locate answer of a phone without canonical ID (observed 2026-11-14/15, n=1)
# --------------------------------------------------------------------------
#
# Shape of the measured push, rebuilt with synthetic values: field 36 of the phone
# record holds `{2: {1: ciphertext (32 bytes), 2: IV (16 bytes)}, 3: 1, 4: Time}`;
# the plaintext is `{1: {1: double, 2: double}, 2: float}` (25 bytes).

_PHONE_LOCATE_NEW_FIELDS = (
    "wifiInformation",
    "simInformation",
    "batteryInformation",
    "phoneInformationField36",
)


def _double_field(number: int, value: float) -> bytes:
    return _varint(number << 3 | 1) + struct.pack("<d", value)


def _float_field(number: int, value: float) -> bytes:
    return _varint(number << 3 | 5) + struct.pack("<f", value)


def _phone_locate_envelope() -> bytes:
    cipher = _len_field(1, b"\xc1" * 32) + _len_field(2, b"\x1f" * 16)
    return _len_field(2, cipher) + _varint_field(3, 1) + _len_field(4, _TIME_SHAPE)


def test_phone_locate_envelope_parses_in_the_measured_shape() -> None:
    record = DeviceUpdate_pb2.DeviceMetadata.PhoneInformation.FromString(
        _len_field(36, _phone_locate_envelope())
    )
    envelope = DeviceUpdate_pb2.PhoneLocationEnvelope.FromString(
        record.phoneInformationField36
    )
    cipher = DeviceUpdate_pb2.PhoneLocationCipher.FromString(envelope.encrypted)
    assert (len(cipher.ciphertext), len(cipher.iv)) == (32, 16)
    assert envelope.phoneLocationEnvelopeField3 == 1
    assert envelope.time == _TIME_SHAPE
    for message in (record, envelope, cipher):
        assert list(UnknownFieldSet(message)) == []

    plaintext = _len_field(
        1, _double_field(1, 1.5) + _double_field(2, -2.25)
    ) + _float_field(2, 11.5)
    assert len(plaintext) == 25
    parsed = DeviceUpdate_pb2.PhoneLocationPlaintext.FromString(plaintext)
    assert (parsed.position.latitude, parsed.position.longitude) == (1.5, -2.25)
    assert parsed.accuracyMeters == 11.5
    assert list(UnknownFieldSet(parsed)) == []


@pytest.mark.parametrize("garbage", _GARBAGE)
def test_foreign_content_in_phone_locate_fields_keeps_the_device_list(
    garbage: bytes,
) -> None:
    """Type rule: a wrong shape in fields 30 to 36 fails neither list nor record."""
    record = b"".join(
        _len_field(number, garbage) for number in (30, 31, 32, 36)
    ) + _varint_field(36, 5)
    device_list = DeviceUpdate_pb2.DevicesList.FromString(
        _len_field(2, _len_field(3, record) + _len_field(5, b"phone"))
    )
    raw = device_list.deviceMetadata[0].phoneInformation
    parsed = DeviceUpdate_pb2.DeviceMetadata.PhoneInformation.FromString(raw)
    assert parsed.wifiInformation == garbage
    assert parsed.phoneInformationField36 == garbage
    assert [f.field_number for f in UnknownFieldSet(parsed)] == [36]


def test_phone_record_locate_fields_are_bytes() -> None:
    """The record is read from `bytes`, but its new fields follow the type rule too."""
    fields = DeviceUpdate_pb2.DeviceMetadata.PhoneInformation.DESCRIPTOR.fields_by_name
    for name in _PHONE_LOCATE_NEW_FIELDS:
        assert fields[name].type == _TYPE_BYTES, name


def test_phone_locate_values_never_reach_developer_output() -> None:
    """Wi-Fi name, SIM name, envelope and key show their length only."""
    ssid, sim, key = b'"example-net"', b"SIM-A", b"\x6b" * 16
    record = DeviceUpdate_pb2.DeviceMetadata.PhoneInformation(
        wifiInformation=_len_field(1, ssid) + _varint_field(2, 3),
        simInformation=_len_field(1, sim) + _varint_field(2, 1),
        batteryInformation=_varint_field(1, 73),
        phoneInformationField36=_phone_locate_envelope(),
    )
    text = decoder.custom_message_formatter(record, "", False)
    for name in ("wifiInformation", "simInformation", "phoneInformationField36"):
        assert f"{name}: <redacted len=" in text
    for value in (ssid.decode(), ssid.hex(), sim.decode(), sim.hex(), "c1" * 32):
        assert value not in text

    forms = (
        DeviceUpdate_pb2.PhoneWifiInformation(ssid=ssid, phoneWifiInformationField2=3),
        DeviceUpdate_pb2.PhoneSimInformation(
            simDisplayName=sim, phoneSimInformationField2=1
        ),
        DeviceUpdate_pb2.PhoneLocationCipher(ciphertext=b"\xc1" * 32, iv=b"\x1f" * 16),
        DeviceUpdate_pb2.ExecuteActionPhoneLocate(phoneLocateField1=key),
    )
    for form in forms:
        form_text = decoder.custom_message_formatter(form, "", False)
        for value in (ssid.decode(), sim.decode(), "c1" * 32, "1f" * 16, key.hex()):
            assert value not in form_text
        redacted = decoder._redacted_copy(form)
        assert all(
            not getattr(redacted, field.name) for field in form.DESCRIPTOR.fields
        ), type(form).__name__

    envelope = DeviceUpdate_pb2.PhoneLocationEnvelope.FromString(
        _phone_locate_envelope()
    )
    envelope_text = decoder.custom_message_formatter(envelope, "", False)
    assert "encrypted: <redacted len=" in envelope_text
    assert "c1" * 32 not in envelope_text
    redacted_envelope = decoder._redacted_copy(envelope)
    assert not redacted_envelope.encrypted
    assert redacted_envelope.phoneLocationEnvelopeField3 == 1

    battery = DeviceUpdate_pb2.PhoneBatteryInformation(batteryLevel=73)
    assert "batteryLevel: 73" in decoder.custom_message_formatter(battery, "", False)


def test_locate_request_reaches_a_phone_by_its_identifier() -> None:
    """Scope field 1 and action 4 as sent on 2026-11-14; the identifier stays hidden."""
    scope = DeviceUpdate_pb2.ExecuteActionScope(
        phone=DeviceUpdate_pb2.PhoneInformation(phoneInformationField1=_PHONE_FIELD1),
        type=DeviceUpdate_pb2.ANDROID_DEVICE,
    )
    action = DeviceUpdate_pb2.ExecuteActionType(
        phoneActionField4=DeviceUpdate_pb2.ExecuteActionPhoneLocate(
            phoneLocateField1=b"\x6b" * 16
        )
    )
    wire = scope.SerializeToString()
    assert wire.startswith(_len_field(1, _varint_field(1, _PHONE_FIELD1)))
    assert not DeviceUpdate_pb2.ExecuteActionScope.FromString(wire).HasField("device")
    assert action.SerializeToString() == _len_field(4, _len_field(1, b"\x6b" * 16))
    text = decoder.custom_message_formatter(scope, "", False)
    assert str(_PHONE_FIELD1) not in text
    field4 = DeviceUpdate_pb2.ExecuteActionType.DESCRIPTOR.fields_by_name[
        "phoneActionField4"
    ]
    assert field4.message_type.name == "ExecuteActionPhoneLocate"
