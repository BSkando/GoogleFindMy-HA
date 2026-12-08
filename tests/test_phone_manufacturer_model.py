# tests/test_phone_manufacturer_model.py
"""A phone row carries the manufacturer and model from the phone record.

Google sent them in the phone record (``DeviceMetadata.phoneInformation``, fields
4 and 3; observed on one phone) for a phone with and without a canonical ID.
Values from the device registration go first. The same record holds the
codename, the carrier and the IMEI, which must never leave the decoder. Every
value here is synthetic.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

import pytest

from custom_components.googlefindmy.const import PHONE_ID_PREFIX
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder

_ANDROID_ID = 1_234_567_890_123_456_789
_CANONIC_ID = "cid-phone-0001"
_MANUFACTURER = "examplecorp"
_MODEL = "EX-1234"
_CODENAME = "excodename"
_CARRIER = "Example Carrier"
_IMEI = b"350000000000017"
_PRIVATE_VALUES = (_CODENAME, _CARRIER, _IMEI.decode(), _IMEI.hex())

_KINDS = pytest.mark.parametrize("kind", ["canonicless", "canonic"])


@pytest.fixture(autouse=True)
def _reset_decoder_state() -> None:
    decoder._reset_canonicless_warning_state()


def _outcome(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Call ``func`` and return its result, or the raised exception as a value."""
    try:
        return func(*args, **kwargs)
    except Exception as err:  # noqa: BLE001 - the test inspects the failure as a value
        return err


def _record(manufacturer: str = _MANUFACTURER, model: str = _MODEL) -> bytes:
    return DeviceUpdate_pb2.DeviceMetadata.PhoneInformation(
        manufacturer=manufacturer,
        modelNumber=model,
        codename=_CODENAME,
        carrier=_CARRIER,
        imei=_IMEI,
    ).SerializeToString()


def _phone(kind: str, record: bytes) -> DeviceUpdate_pb2.DeviceMetadata:
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.userDefinedDeviceName = "Phone"
    ident = device.identifierInformation
    ident.type = DeviceUpdate_pb2.IDENTIFIER_ANDROID
    ident.phoneInformation.phoneInformationField1 = _ANDROID_ID
    if kind == "canonic":
        ident.phoneInformation.canonicIds.canonicId.add().id = _CANONIC_ID
    device.phoneInformation = record
    return device


def _phone_id_for(android_id: int) -> str:
    return f"{PHONE_ID_PREFIX}{android_id % 97:032x}"


def _rows(device: DeviceUpdate_pb2.DeviceMetadata) -> Any:
    listing = DeviceUpdate_pb2.DevicesList()
    listing.deviceMetadata.add().CopyFrom(device)
    return _outcome(
        decoder.get_devices_with_location,
        listing,
        emit_canonicless_diagnostics=True,
        phone_id_for=_phone_id_for,
    )


def _phone_row(kind: str, record: bytes) -> dict[str, Any]:
    rows = _rows(_phone(kind, record))
    assert not isinstance(rows, BaseException), type(rows).__name__
    assert isinstance(rows, list)
    assert len(rows) == 1
    row = rows[0]
    expected_id = _CANONIC_ID if kind == "canonic" else None
    if expected_id is None:
        assert row["id"].startswith(PHONE_ID_PREFIX)
    else:
        assert row["id"] == expected_id
    return row


@_KINDS
def test_phone_row_reads_manufacturer_and_model(kind: str) -> None:
    row = _phone_row(kind, _record())
    assert row["manufacturer"] == _MANUFACTURER
    assert row["model"] == _MODEL


def test_registration_values_go_first() -> None:
    device = _phone("canonic", _record())
    registration = device.information.deviceRegistration
    registration.manufacturer = "registeredcorp"
    registration.model = "REG-1"
    rows = _rows(device)
    assert not isinstance(rows, BaseException), type(rows).__name__
    assert [(row["manufacturer"], row["model"]) for row in rows] == [
        ("registeredcorp", "REG-1")
    ]


def test_malformed_record_is_reported_once(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger=decoder._LOGGER.name)
    _phone_row("canonicless", b"\x0a\x7f\x01")
    reports = [
        record
        for record in caplog.records
        if record.getMessage().startswith("Phone record of a device entry not readable")
    ]
    assert len(reports) == 1


@_KINDS
def test_blank_value_counts_as_missing(kind: str) -> None:
    row = _phone_row(kind, _record(manufacturer="   ", model=""))
    assert row["manufacturer"] is None
    assert row["model"] is None


@_KINDS
def test_codename_and_carrier_never_leave_the_decoder(
    kind: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger=decoder._LOGGER.name)
    device = _phone(kind, _record())
    row = _phone_row(kind, _record())
    developer_output = decoder.custom_message_formatter(device, "", False)
    for value in _PRIVATE_VALUES:
        assert value not in repr(row), value
        assert value not in caplog.text, value
        assert value not in developer_output, value


@_KINDS
def test_phone_record_never_logged_as_a_whole(
    kind: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger=decoder._LOGGER.name)
    _phone_row(kind, _record())
    for value in _PRIVATE_VALUES:
        assert value not in caplog.text, value


@_KINDS
def test_malformed_phone_information_keeps_the_row(kind: str) -> None:
    # A length-delimited field 1 that claims 127 bytes and carries one.
    row = _phone_row(kind, b"\x0a\x7f\x01")
    assert row["manufacturer"] is None
    assert row["model"] is None
