# tests/test_location_future_limit.py
"""One report stamped too far ahead must not displace a good one.

Decoder and coordinator share one limit for report times; pairing and creation
dates keep their own, wider one.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest
from cryptography.exceptions import InvalidTag
from freezegun.api import FrozenDateTimeFactory
from google.protobuf.timestamp_pb2 import Timestamp

from custom_components.googlefindmy import const
from custom_components.googlefindmy.Auth import fcm_receiver_ha
from custom_components.googlefindmy.coordinator import cache as coordinator_cache
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker import (
    decrypt_locations,
)
from custom_components.googlefindmy.ProtoDecoders import Common_pb2, DeviceUpdate_pb2
from custom_components.googlefindmy.ProtoDecoders.decoder import _select_best_location
from tests.test_coordinator_significance import _PRIOR_FIX, _fusing_coordinator

_NOW = 1_700_100_000
_HOUR = 3600
_LIMIT = 2 * _HOUR
_GOOD_LAT = 52.0
_FUTURE_LAT = 48.0
_BAD_KEY = b"does-not-authenticate"


@pytest.fixture(autouse=True)
def _environment(
    monkeypatch: pytest.MonkeyPatch, freezer: FrozenDateTimeFactory
) -> None:
    """Freeze the clock and let the ciphertext carry the latitude."""

    freezer.move_to("2023-11-16T02:00:00+00:00")  # _NOW

    async def identity_key(*_args: object, **_kwargs: object) -> list[bytes]:
        return [b"\x42" * 32]

    async def decrypt(_key: bytes, encrypted: bytes) -> bytes:
        if encrypted == _BAD_KEY:
            raise InvalidTag
        location = DeviceUpdate_pb2.Location()
        location.latitude = int(float(encrypted) * 1e7)
        location.longitude = int(13.0 * 1e7)
        location.altitude = 5
        return location.SerializeToString()

    monkeypatch.setattr(decrypt_locations, "async_retrieve_identity_key", identity_key)
    monkeypatch.setattr(decrypt_locations, "_offload_decrypt_aes", decrypt)


def _answer(*reports: tuple[bytes | str, int]) -> DeviceUpdate_pb2.DeviceUpdate:
    """Build an answer of own reports (bytes) and place names (str)."""

    update = DeviceUpdate_pb2.DeviceUpdate()
    information = update.deviceMetadata.information
    information.deviceRegistration.SetInParent()
    container = (
        information.locationInformation.reports.recentLocationAndNetworkLocations
    )
    for content, ahead in reports:
        report = container.networkLocations.add()
        if isinstance(content, str):
            report.status = Common_pb2.Status.SEMANTIC
            report.semanticLocation.locationName = content
        else:
            report.status = Common_pb2.Status.LAST_KNOWN
            report.geoLocation.accuracy = 20.0
            report.geoLocation.encryptedReport.encryptedLocation = content
            report.geoLocation.encryptedReport.isOwnReport = True
        container.networkLocationTimestamps.add().seconds = _NOW + ahead
    return update


async def _decode(update: DeviceUpdate_pb2.DeviceUpdate) -> list[dict[str, Any]]:
    return await decrypt_locations.async_decrypt_location_response_locations(
        update, cache=object()
    )


_GOOD = (str(_GOOD_LAT).encode(), -600)


def _row(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Select the best record, reduced to its position and stamp.

    The coordinator double carries no identity key registry. An own report skips
    the speed gate, which is not under test.
    """

    best, _ = _select_best_location(records)
    assert best is not None
    keys = ("latitude", "longitude", "accuracy", "last_seen", "is_own_report")
    return {key: best[key] for key in keys}


def _future(ahead: int) -> tuple[bytes, int]:
    return str(_FUTURE_LAT).encode(), ahead


@pytest.mark.asyncio
@pytest.mark.parametrize("ahead_h", [3, 10, 23, 25])
async def test_good_report_survives_a_future_one_up_to_the_cache(ahead_h: int) -> None:
    """Decoder, selection and coordinator deliver the good report."""

    row = _row(await _decode(_answer(_GOOD, _future(ahead_h * _HOUR))))
    coordinator, _counts = _fusing_coordinator(
        _PRIOR_FIX | {"last_seen": float(_NOW - 2 * _HOUR)}
    )
    coordinator.update_device_cache("device-1", row)

    cached = coordinator._device_location_data["device-1"]
    assert cached["latitude"] == pytest.approx(_GOOD_LAT)
    assert cached["last_seen"] == _NOW - 600


async def _push(
    monkeypatch: pytest.MonkeyPatch, update: DeviceUpdate_pb2.DeviceUpdate
) -> tuple[dict[str, Any], bool, list[str]]:
    """Decode a push; return best record, proof and entries told of a success."""

    monkeypatch.setattr(
        fcm_receiver_ha.decoder_module,
        "parse_device_update_protobuf",
        lambda _hex: update,
    )
    receiver = fcm_receiver_ha.FcmReceiverHA()
    receiver._entry_caches["entry"] = object()  # type: ignore[assignment]

    told: list[str] = []
    monkeypatch.setattr(receiver, "_note_decrypt_success_for_entry", told.append)
    best, proven = await receiver._decode_background_update_async("entry", "00")
    return best, proven, told


@pytest.mark.asyncio
async def test_good_report_survives_a_future_one_on_the_push_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The push path ranks on its own and must get the good report too."""

    best, proven, _told = await _push(monkeypatch, _answer(_GOOD, _future(3 * _HOUR)))

    assert best["latitude"] == pytest.approx(_GOOD_LAT)
    assert proven is True


@pytest.mark.asyncio
async def test_a_future_place_name_does_not_displace_a_good_report() -> None:
    """Place-only records obey the same limit."""

    records = await _decode(_answer(_GOOD, ("Home", 3 * _HOUR)))

    assert [record["latitude"] for record in records] == [_GOOD_LAT]


@pytest.mark.asyncio
@pytest.mark.parametrize(("ahead", "kept"), [(_LIMIT, 2), (_LIMIT + 1, 1)])
async def test_limit_of_the_decoder(
    ahead: int, kept: int, caplog: pytest.LogCaptureFixture
) -> None:
    """Exactly two hours ahead is accepted, one second more is not."""

    caplog.set_level(logging.DEBUG, logger=decrypt_locations.__name__)
    assert len(await _decode(_answer(_GOOD, _future(ahead)))) == kept
    dropped = [
        record.levelno
        for record in caplog.records
        if "too far in the future" in record.getMessage()
    ]
    assert dropped == [logging.DEBUG] * (2 - kept)


@pytest.mark.parametrize(("ahead", "accepted"), [(_LIMIT, True), (_LIMIT + 1, False)])
def test_limit_of_the_coordinator(ahead: int, accepted: bool) -> None:
    """The coordinator draws the line at the same second."""

    coordinator, counts = _fusing_coordinator(
        _PRIOR_FIX | {"last_seen": float(_NOW - _HOUR)}
    )
    coordinator.update_device_cache(
        "device-1", _PRIOR_FIX | {"latitude": _GOOD_LAT, "last_seen": _NOW + ahead}
    )

    cached = coordinator._device_location_data["device-1"]
    assert (cached["last_seen"] == _NOW + ahead) is accepted
    assert counts.get("future_ts_drop_count", 0) == (0 if accepted else 1)


def test_decoder_and_coordinator_share_one_constant() -> None:
    """Both modules read the location limit of ``const``."""

    name = "MAX_ACCEPTED_LOCATION_FUTURE_DRIFT_S"
    shared = getattr(const, name)
    assert shared == _LIMIT
    assert getattr(decrypt_locations, name) is shared
    assert getattr(coordinator_cache, name) is shared


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reports",
    [
        (_future(3 * _HOUR), _future(4 * _HOUR)),
        (("Home", 3 * _HOUR), ("Work", 4 * _HOUR)),
    ],
    ids=["coordinates", "places"],
)
async def test_only_future_reports_reach_the_coordinator_and_are_counted(
    reports: tuple[tuple[bytes | str, int], ...],
) -> None:
    """With the system clock behind, the coordinator keeps its drop counter."""

    records = await _decode(_answer(*reports))
    assert len(records) == 2

    coordinator, counts = _fusing_coordinator()
    coordinator.update_device_cache("device-1", _row(records))
    assert counts["future_ts_drop_count"] == 1


@pytest.mark.asyncio
async def test_a_future_report_still_proves_the_identity_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The only report that authenticated stays the proof on poll and push.

    Without it the other own report, which fails, would raise the key mismatch
    error, or the reauth budget would not be cleared.
    """

    update = _answer((_BAD_KEY, -600), ("Home", -300), _future(3 * _HOUR))

    assert decrypt_locations.any_real_location_record(await _decode(update))
    _best, proven, told = await _push(monkeypatch, update)
    assert proven is True
    assert told == ["entry"]


@pytest.mark.parametrize(
    "normalize",
    [
        decrypt_locations.normalize_pair_date_value,
        decrypt_locations.normalize_creation_timestamp_value,
    ],
)
@pytest.mark.parametrize("as_message", [False, True])
@pytest.mark.parametrize(
    ("ahead", "accepted"),
    [(3 * _HOUR, True), (24 * _HOUR, True), (24 * _HOUR + 1, False)],
)
def test_registration_dates_keep_24_hours(
    normalize: Any, as_message: bool, ahead: int, accepted: bool
) -> None:
    """Pairing and creation dates do not follow the location limit."""

    stamp = _NOW + ahead
    raw = Timestamp(seconds=stamp) if as_message else stamp

    assert normalize(raw, now_wall=float(_NOW)) == (stamp if accepted else None)
