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

import logging

import pytest

from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker import (
    location_request,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.location_request import (
    create_location_request,
)
from custom_components.googlefindmy.ProtoDecoders.DeviceUpdate_pb2 import (
    DeviceType,
    ExecuteActionRequest,
    SpotContributorType,
)

_BUILT_PREFIX = "Locate request built:"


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


def _build(contributor_mode: str) -> ExecuteActionRequest:
    return _parse(
        create_location_request(
            "00000000-0000-0000-0000-000000000001",
            "fcm-registration-token",
            "00000000-0000-0000-0000-000000000000",
            contributor_mode=contributor_mode,
        )
    )


@pytest.mark.parametrize(
    ("contributor_mode", "expected_contributor"),
    [
        ("high_traffic", "FMDN_HIGH_TRAFFIC"),
        ("in_all_areas", "FMDN_ALL_LOCATIONS"),
    ],
)
def test_locate_request_logs_built_requester_type(
    caplog: pytest.LogCaptureFixture,
    contributor_mode: str,
    expected_contributor: str,
) -> None:
    """The DEBUG line reports the request types read back from the built message.

    The line is the marker that tells, from a debug log alone, which request
    shape ran. Its values must come from the message that is serialized, not
    from constants, so they are compared with the parsed payload.
    """
    caplog.set_level(logging.DEBUG, logger=location_request.__name__)

    request = _build(contributor_mode)

    records = [
        record
        for record in caplog.records
        if record.name == location_request.__name__
        and record.msg.startswith(_BUILT_PREFIX)
    ]
    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.DEBUG
    assert record.args == (
        DeviceType.Name(request.requestMetadata.type),
        DeviceType.Name(request.scope.type),
        SpotContributorType.Name(request.action.locateTracker.contributorType),
    )
    assert record.args[0] == "ANDROID_DEVICE"
    assert record.args[2] == expected_contributor


def test_locate_request_log_skipped_above_debug(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Coverage for the false branch of the DEBUG guard: no line above DEBUG.

    This does not detect a fault of its own; it only exercises the branch.
    """
    caplog.set_level(logging.INFO, logger=location_request.__name__)

    _build("in_all_areas")

    assert not [
        record
        for record in caplog.records
        if record.getMessage().startswith(_BUILT_PREFIX)
    ]
