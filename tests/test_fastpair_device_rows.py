# tests/test_fastpair_device_rows.py
"""A Fast Pair entry (identifier type 5) of the device list yields one device row.

Its canonical ID sits in the identifier's Fast Pair block (field 5), its device type
and model in the Fast Pair record (``DeviceMetadata`` field 10). The record also
carries key material; the row never takes a key from there. Every value is synthetic
(``tests/helpers/fastpair_wire.py``).
"""

from __future__ import annotations

import itertools
from typing import Any, cast

import pytest

from custom_components.googlefindmy.api import GoogleFindMyAPI
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder
from google.protobuf.message import Message
from tests.helpers import fastpair_wire

# Invented Android IDs of the observed shape (19 digits), never a measured value.
_ANDROID_IDS = itertools.count(3_456_789_012_345_678_901, 7_001)

# The five row fields a device registration fills with key material.
_KEY_FIELDS = (
    "encrypted_identity_key",
    "encrypted_account_key",
    "owner_key_version",
    "secrets_creation_date",
    "identity_key",
)

_GARBAGE = b"\xff\xff"  # an unterminated varint: no message parses from it


@pytest.fixture(autouse=True)
def _reset_decoder_state() -> None:
    decoder._reset_canonicless_warning_state()


def _entry(**kwargs: Any) -> DeviceUpdate_pb2.DeviceMetadata:
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.ParseFromString(fastpair_wire.fast_pair_entry(**kwargs))
    return device


def _tracker(canonic: str) -> DeviceUpdate_pb2.DeviceMetadata:
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.userDefinedDeviceName = "Tag"
    device.identifierInformation.type = DeviceUpdate_pb2.IDENTIFIER_SPOT
    device.identifierInformation.canonicIds.canonicId.add().id = canonic
    return device


def _listing(*devices: DeviceUpdate_pb2.DeviceMetadata) -> DeviceUpdate_pb2.DevicesList:
    listing = DeviceUpdate_pb2.DevicesList()
    for device in devices:
        listing.deviceMetadata.add().CopyFrom(device)
    return listing


def _rows(*devices: DeviceUpdate_pb2.DeviceMetadata) -> list[dict[str, Any]]:
    return decoder.get_devices_with_location(_listing(*devices))


def _action_bytes(number: int) -> bytes:
    action = DeviceUpdate_pb2.DeviceMetadata.SupportedActions()
    getattr(action.type, f"phoneActionField{number}").SetInParent()
    return action.SerializeToString()


def test_fast_pair_entry_yields_a_row_with_its_id() -> None:
    listing = DeviceUpdate_pb2.DevicesList()
    listing.ParseFromString(fastpair_wire.devices_list(fastpair_wire.fast_pair_entry()))
    rows = decoder.get_devices_with_location(listing)

    assert [row["id"] for row in rows] == [fastpair_wire.FAST_PAIR_ID]
    row = rows[0]
    assert row["name"] == fastpair_wire.FAST_PAIR_NAME
    assert row["device_type"] == fastpair_wire.DEVICE_TYPE_EARBUDS
    assert row["identifier_type"] == "fastpair"


def test_second_device_type_also_yields_a_row() -> None:
    rows = _rows(_entry(canonic_id="fp-type-3", device_type=3))

    assert [row["id"] for row in rows] == ["fp-type-3"]
    assert rows[0]["device_type"] == 3
    assert rows[0]["identifier_type"] == "fastpair"


def test_canonic_ids_are_read_from_fast_pair_information() -> None:
    listing = _listing(_entry(), _tracker("cid-tag"))

    assert decoder.get_canonic_ids(listing) == [
        (fastpair_wire.FAST_PAIR_NAME, fastpair_wire.FAST_PAIR_ID),
        ("Tag", "cid-tag"),
    ]


def test_first_canonic_id_reads_fast_pair_id() -> None:
    assert decoder._first_canonic_id(_entry()) == fastpair_wire.FAST_PAIR_ID


def test_identifier_structure_counts_fast_pair_id() -> None:
    assert decoder._identifier_structure(_entry()) == (
        "IDENTIFIER_FASTPAIR",
        False,
        0,
        1,
    )


def test_phone_helpers_return_none_for_fast_pair() -> None:
    """A type-5 entry with a phone-shaped block and action 4 is no phone target."""
    android_id = next(_ANDROID_IDS)
    device = _entry()
    phone = device.identifierInformation.phoneInformation
    phone.phoneInformationField1 = android_id
    phone.canonicIds.canonicId.add().id = "cid-fp-phone"
    device.supportedActions.append(_action_bytes(4))

    assert decoder.owned_phone_target(device) is None
    assert decoder.canonicless_android_id(device) is None

    # ``api._phone_targets`` is filled only from these two helpers.
    api = GoogleFindMyAPI(cache=cast(Any, _TokenCache()))
    api._phone_id_key = b"k" * 32
    api._decoder_token_cache = lambda: api._cache  # type: ignore[method-assign]
    api._process_device_list_response(_listing(device).SerializeToString().hex())
    assert api._phone_targets == {}


def test_fast_pair_record_parses_registration_as_message() -> None:
    information = decoder.fast_pair_record_of(_entry())

    assert isinstance(information, Message)
    registration = information.deviceRegistration
    assert isinstance(registration, DeviceUpdate_pb2.DeviceRegistration)
    assert (
        registration.deviceTypeInformation.deviceType
        == fastpair_wire.DEVICE_TYPE_EARBUDS
    )


def test_fast_pair_row_carries_no_key_material() -> None:
    rows = _rows(_entry())

    assert len(rows) == 1
    row = rows[0]
    for name in _KEY_FIELDS:
        assert row[name] is None, name
    text = repr(row)
    key = fastpair_wire.FAST_PAIR_KEY
    assert key.decode() not in text
    assert key.hex() not in text


@pytest.mark.parametrize("field", ["field_5", "field_10"])
def test_malformed_fast_pair_block_keeps_the_list(field: str) -> None:
    device = _entry()
    if field == "field_5":
        device.identifierInformation.fastPairInformation = _GARBAGE
        assert decoder.fast_pair_information_of(device) is None
    else:
        device.fastPairInformation = _GARBAGE
        assert decoder.fast_pair_record_of(device) is None

    ids = [row["id"] for row in _rows(device, _tracker("cid-tag"))]
    assert "cid-tag" in ids
    if field == "field_10":
        assert fastpair_wire.FAST_PAIR_ID in ids


def test_entry_without_identifier_block_is_no_fast_pair_entry() -> None:
    assert decoder._is_fast_pair_entry(object()) is False


def test_fast_pair_entry_without_record_keeps_its_row() -> None:
    device = _entry()
    device.ClearField("fastPairInformation")

    assert decoder.fast_pair_record_of(device) is None
    rows = _rows(device)
    assert [row["id"] for row in rows] == [fastpair_wire.FAST_PAIR_ID]
    assert rows[0]["identifier_type"] == "fastpair"
    assert rows[0]["device_type"] is None


def test_fast_pair_record_without_device_type_still_gives_the_model() -> None:
    record = DeviceUpdate_pb2.DeviceMetadata.FastPairInformation()
    record.information.deviceRegistration.model = "Example Model"
    device = _entry()
    device.fastPairInformation = record.SerializeToString()

    rows = _rows(device)

    assert [row["id"] for row in rows] == [fastpair_wire.FAST_PAIR_ID]
    assert rows[0]["device_type"] is None
    assert rows[0]["model"] == "Example Model"


class _TokenCache:
    """A cache the API treats as a real token cache."""

    entry_id = "fastpair-entry"

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}

    async def async_get_cached_value(self, key: str) -> Any:
        return self.data.get(key)

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        self.data[key] = value
