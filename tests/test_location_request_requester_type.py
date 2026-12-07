# tests/test_location_request_requester_type.py
"""Regression test for the crowdsourced-report requester type (issue #127).

Google stopped serving crowdsourced (FMDN network) reports to clients that
identify as ``SPOT_DEVICE`` around 2026-12-01 12:20 UTC. The Find Hub web app
asks as ``ANDROID_DEVICE`` and keeps working. The locate request must therefore
use ``ANDROID_DEVICE`` for ``requestMetadata.type`` while ``scope.type`` stays
``SPOT_DEVICE`` (the tracker being located).

See leonboe1/GoogleFindMyTools#127 and PR #128.
"""

from __future__ import annotations

from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.location_request import (
    create_location_request,
)
from custom_components.googlefindmy.ProtoDecoders.DeviceUpdate_pb2 import (
    DeviceType,
    ExecuteActionRequest,
)


def _parse(hex_payload: str) -> ExecuteActionRequest:
    request = ExecuteActionRequest()
    request.ParseFromString(bytes.fromhex(hex_payload))
    return request


def test_locate_request_asks_as_android_device() -> None:
    """The locate request must identify the requester as an Android device."""
    request = _parse(
        create_location_request(
            "00000000-0000-0000-0000-000000000001",
            "fcm-registration-token",
            "00000000-0000-0000-0000-000000000000",
        )
    )

    assert request.requestMetadata.type == DeviceType.ANDROID_DEVICE
    assert request.scope.type == DeviceType.SPOT_DEVICE
    assert request.action.HasField("locateTracker")
