# tests/test_aggregated_not_owner.py
"""An AGGREGATED report is never an owner report, on every downstream reader.

Google re-encrypts an AGGREGATED report (a server-side aggregate of foreign
finder sightings) with the owner key, so ``publicKeyRandom`` is empty and
``is_network_report`` is False, and it may still set ``isOwnReport=True``
(observed live on 2026-12-07). Before the fix such a row was labelled
``owner`` (rank 3), skipped the speed gate and superseded the round-trip
anchor like a genuine own GPS fix.

``WrappedLocation`` now drops the flag for AGGREGATED. These tests start from
the constructor, build the row the way ``decrypt_locations`` does, and check
each reader of ``is_own_report``: the source label, the stored Fused row, the
speed gate and the round-trip anchor. Two guards keep the fix narrow: a
CROWDSOURCED report with an empty ``publicKeyRandom`` keeps its owner label,
and the integration's own uploader (non-empty ``publicKeyRandom``) stays
``crowdsourced``.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator.cache import CacheOperations
from custom_components.googlefindmy.coordinator.helpers.cache import (
    sanitize_decoder_row,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.decrypted_location import (
    WrappedLocation,
)
from custom_components.googlefindmy.ProtoDecoders import Common_pb2
from tests.helpers.config_entries_stub import make_config_entry

AGGREGATED = int(Common_pb2.Status.AGGREGATED)
CROWDSOURCED = int(Common_pb2.Status.CROWDSOURCED)
LAST_KNOWN = int(Common_pb2.Status.LAST_KNOWN)

BASE_TS = 1_700_000_000
HOME = (48.100000, 11.400000)
# About 250 km north of HOME: any accuracy sum is far below the distance, so
# the fusion takes its clear-jump branch.
FAR = (50.350000, 11.400000)


def _wrapped(
    status: int, *, is_own_report: bool = True, is_network_report: bool = False
) -> WrappedLocation:
    return WrappedLocation(
        decrypted_location=b"",
        time=0.0,
        accuracy=20.0,
        status=status,
        is_own_report=is_own_report,
        is_network_report=is_network_report,
        name="",
    )


def _row(
    wrapped: WrappedLocation,
    *,
    lat: float = FAR[0],
    lon: float = FAR[1],
    last_seen: float = BASE_TS,
    accuracy: float = 20.0,
) -> dict[str, Any]:
    """The row ``decrypt_locations`` builds from a decrypted report."""

    return {
        "latitude": lat,
        "longitude": lon,
        "accuracy": accuracy,
        "last_seen": last_seen,
        "status": Common_pb2.Status.Name(wrapped.status),
        "status_code": wrapped.status,
        "is_own_report": wrapped.is_own_report,
        "is_network_report": wrapped.is_network_report,
    }


# ------------------------------------------------------------- label (T-ETIKETT)


@pytest.mark.parametrize(
    ("status", "is_network_report", "own", "rank", "label"),
    [
        # T-ETIKETT: the live case. Red before the fix (owner, rank 3).
        pytest.param(AGGREGATED, False, False, 1, "aggregated", id="aggregated"),
        # T-CROWD-BLEIBT: unmeasured whether this can be an own device, so the
        # fix must not touch it.
        pytest.param(CROWDSOURCED, False, True, 3, "owner", id="crowdsourced-kept"),
        # T-UPLOADER: the integration's own uploader carries a non-empty
        # publicKeyRandom; invariant 1 already drops its flag.
        pytest.param(
            CROWDSOURCED, True, False, 2, "crowdsourced", id="uploader-network"
        ),
        # A genuine own GPS fix keeps everything.
        pytest.param(LAST_KNOWN, False, True, 3, "owner", id="own-gps"),
    ],
)
def test_server_own_flag_and_resulting_label(
    status: int, is_network_report: bool, own: bool, rank: int, label: str
) -> None:
    wrapped = _wrapped(status, is_network_report=is_network_report)

    assert wrapped.is_own_report is own
    row = sanitize_decoder_row(_row(wrapped))
    assert row["source_label"] == label
    assert row["source_rank"] == rank


def test_aggregated_without_server_flag_stays_not_own() -> None:
    assert _wrapped(AGGREGATED, is_own_report=False).is_own_report is False


# ------------------------------------------------------------- speed gate and anchor


def _fusion_coord(*, round_trip: bool) -> MagicMock:
    coord = MagicMock(spec=CacheOperations)
    coord._device_location_data = {
        "dev": {
            "latitude": HOME[0],
            "longitude": HOME[1],
            "accuracy": 20.0,
            "last_seen": BASE_TS,
            "location_type": "sensor",
        }
    }
    coord.increment_stat = MagicMock()
    coord._speed_gate_enabled = MagicMock(return_value=True)
    coord._round_trip_confirm_enabled = MagicMock(return_value=round_trip)
    return coord


def test_aggregated_teleport_is_rejected_by_the_speed_gate() -> None:
    """T-SPRUNG: 250 km in 300 s with the server's own flag no longer passes."""

    coord = _fusion_coord(round_trip=False)
    row = _row(_wrapped(AGGREGATED), last_seen=BASE_TS + 300)

    accepted = CacheOperations._apply_weighted_location_fusion(coord, "dev", row)

    assert accepted is False
    coord.increment_stat.assert_called_once_with("speed_gate_rejects")


def test_own_teleport_still_bypasses_the_speed_gate() -> None:
    coord = _fusion_coord(round_trip=False)
    row = _row(_wrapped(LAST_KNOWN), last_seen=BASE_TS + 300)

    assert CacheOperations._apply_weighted_location_fusion(coord, "dev", row) is True
    coord.increment_stat.assert_not_called()


@pytest.mark.parametrize(
    ("status", "supersedes"),
    [
        # T-ANKER: red before the fix (the flag made it supersede the anchor).
        pytest.param(AGGREGATED, False, id="aggregated"),
        pytest.param(LAST_KNOWN, True, id="own-gps"),
    ],
)
def test_round_trip_anchor_supersede(status: int, supersedes: bool) -> None:
    """Only a genuine own fix supersedes the round-trip anchor.

    Three hours for 250 km is plausible travel, so the speed gate lets both
    reports through and the anchor marker is the only difference.
    """

    coord = _fusion_coord(round_trip=True)
    row = _row(_wrapped(status), last_seen=BASE_TS + 3 * 3600)

    CacheOperations._apply_weighted_location_fusion(coord, "dev", row)

    assert bool(row.get("_supersede_round_trip_anchor")) is supersedes


# ------------------------------------------------------------- stored Fused row (T-FUSED)


class _DummyCache:
    async def async_get_cached_value(self, _key: str) -> None:  # pragma: no cover
        return None

    async def async_set_cached_value(
        self, _key: str, _value: object
    ) -> None:  # pragma: no cover
        return None


class _DummyBus:
    def async_listen(
        self, *_args: object, **_kwargs: object
    ) -> Any:  # pragma: no cover
        return lambda: None

    def async_fire(self, *_args: object, **_kwargs: object) -> None:  # pragma: no cover
        return None


class _DummyHass:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.bus = _DummyBus()
        self.data: dict[str, Any] = {}

    def async_create_task(self, coro: Any, *, name: str | None = None) -> Any:
        return self.loop.create_task(coro, name=name)


async def _coordinator(monkeypatch: pytest.MonkeyPatch) -> GoogleFindMyCoordinator:
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    coordinator = GoogleFindMyCoordinator(
        _DummyHass(asyncio.get_running_loop()), cache=_DummyCache()
    )
    coordinator.config_entry = make_config_entry(
        entry_id="entry-id", options={}, data={}, title="Test Entry"
    )
    coordinator._get_google_home_filter = lambda: None
    coordinator.increment_stat = MagicMock()  # type: ignore[method-assign]
    return coordinator


async def _settle(coordinator: GoogleFindMyCoordinator) -> None:
    save_task = coordinator._stats_save_task
    if save_task is not None:
        save_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await save_task


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "label"),
    [
        # Red before the fix: the Fused row inherited ``owner``.
        pytest.param(AGGREGATED, "aggregated", id="aggregated"),
        pytest.param(LAST_KNOWN, "owner", id="own-gps"),
    ],
)
async def test_fused_row_label_follows_the_incoming_report(
    monkeypatch: pytest.MonkeyPatch, status: int, label: str
) -> None:
    """T-FUSED: the push path fuses first and labels the stored row afterwards."""

    now = time.time()
    coordinator = await _coordinator(monkeypatch)
    coordinator.update_device_cache(
        "dev",
        {
            "latitude": 49.866,
            "longitude": 10.839,
            "accuracy": 50.0,
            "last_seen": now - 600.0,
            "status": "coordinate",
        },
    )
    report = _row(
        _wrapped(status),
        lat=49.8663,
        lon=10.839,
        accuracy=50.0,
        last_seen=now - 300.0,
    )

    coordinator.update_device_cache("dev", report)
    await _settle(coordinator)

    stored = coordinator._device_location_data["dev"]
    assert stored["status"] == "Fused (Weighted)"
    assert stored["source_label"] == label
