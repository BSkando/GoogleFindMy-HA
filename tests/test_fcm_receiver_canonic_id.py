"""Regression tests for canonical ID extraction."""

from __future__ import annotations

import base64
from types import SimpleNamespace

import pytest

from custom_components.googlefindmy.Auth import fcm_receiver_ha
from custom_components.googlefindmy.Auth.fcm_receiver_ha import FcmReceiverHA
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder
from tests.helpers import fastpair_wire


class _DummyId:
    """Simple container for canonical ID values."""

    def __init__(self, identifier: str) -> None:
        self.id = identifier


class _DummyIdentifierInformation:
    """Stub identifierInformation payload with both ID layouts present."""

    def __init__(
        self, type_value: int, direct_ids: list[str], phone_ids: list[str]
    ) -> None:
        self.type = type_value
        self.canonicIds = SimpleNamespace(
            canonicId=[_DummyId(identifier) for identifier in direct_ids]
        )
        self.phoneInformation = SimpleNamespace(
            canonicIds=SimpleNamespace(
                canonicId=[_DummyId(identifier) for identifier in phone_ids]
            )
        )


class _DummyDeviceUpdate:
    """Stub DeviceUpdate protobuf with deviceMetadata populated."""

    def __init__(self, info: _DummyIdentifierInformation) -> None:
        self.deviceMetadata = SimpleNamespace(identifierInformation=info)

    def HasField(self, name: str) -> bool:  # noqa: N802
        return name == "deviceMetadata"


def test_extract_canonic_id_android_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """Android responses use phoneInformation.canonicIds when type == 1."""

    receiver = FcmReceiverHA()
    expected_id = "android-canonic-id"

    info = _DummyIdentifierInformation(
        type_value=1,
        direct_ids=["tracker-id"],
        phone_ids=[expected_id],
    )
    device_update = _DummyDeviceUpdate(info)

    monkeypatch.setattr(
        fcm_receiver_ha.decoder_module,
        "parse_device_update_protobuf",
        lambda _hex: device_update,
    )

    assert receiver._extract_canonic_id_from_response("00ff") == expected_id


@pytest.mark.asyncio
async def test_fast_pair_locate_answer_reaches_the_waiting_request() -> None:
    """A Fast Pair device answers in the tracker form, under its listed id.

    The device list carries the id in ``fastPairInformation`` (type 5, field 5);
    the answer to a locate request was measured with type 2 and the id in
    ``canonicIds`` (field 3) (one device, three answers, 2026-11-17). Both must
    name the same device, or the waiting request never ends.
    """
    listing = DeviceUpdate_pb2.DevicesList.FromString(
        fastpair_wire.devices_list(fastpair_wire.fast_pair_entry())
    )
    (row,) = decoder.get_devices_with_location(listing, cache=None)

    answer = DeviceUpdate_pb2.DeviceUpdate()
    identifier = answer.deviceMetadata.identifierInformation
    identifier.type = DeviceUpdate_pb2.IDENTIFIER_SPOT
    identifier.canonicIds.canonicId.add().id = fastpair_wire.FAST_PAIR_ID
    wire = answer.SerializeToString()

    receiver = FcmReceiverHA()
    delivered: list[tuple[str, str]] = []
    receiver.location_update_callbacks[row["id"]] = lambda canonic_id, payload: (
        delivered.append((canonic_id, payload))
    )
    await receiver._handle_notification_async(
        "entry-fast-pair",
        {
            "data": {
                "com.google.android.apps.adm.FCM_PAYLOAD": base64.b64encode(
                    wire
                ).decode("ascii")
            }
        },
    )

    assert delivered == [(fastpair_wire.FAST_PAIR_ID, wire.hex())]
