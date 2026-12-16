# tests/test_cache_update_branches.py
"""Edge paths of ``CacheOperations`` that the scenario suites do not reach.

Each test drives one guard or fallback of ``coordinator/cache.py`` through the
real method and asserts its observable effect: the guard returns early without
writing, an optional hook that is missing does not stop the commit, a missing
store does not crash. Coordinates are fictitious offsets in the open Atlantic.
"""

from __future__ import annotations

import math
from collections import Counter
from datetime import UTC, datetime
from typing import Any

import pytest
from freezegun.api import FrozenDateTimeFactory
from homeassistant.core import HomeAssistant

from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import cache as cache_mod

ORIGIN = (45.0, -30.0)  # fictitious, not a place anyone lives
T0 = 1_800_000_000.0
KEY_HEX = "aa" * 32
KEY = bytes.fromhex(KEY_HEX)
_EARTH_RADIUS_M = 6_371_008.8


def _place(east_m: float, north_m: float) -> tuple[float, float]:
    """Return (lat, lon) of an east/north offset from ``ORIGIN``."""
    lat = ORIGIN[0] + math.degrees(north_m / _EARTH_RADIUS_M)
    lon = ORIGIN[1] + math.degrees(
        east_m / (_EARTH_RADIUS_M * math.cos(math.radians(ORIGIN[0])))
    )
    return lat, lon


def _row(
    offset: tuple[float, float] = (0.0, 0.0),
    accuracy: float = 10.0,
    seen: float = T0,
    **extra: Any,
) -> dict[str, Any]:
    """A crowd report as the decrypt layer hands it to the cache."""
    lat, lon = _place(*offset)
    row: dict[str, Any] = {
        "latitude": lat,
        "longitude": lon,
        "accuracy": accuracy,
        "last_seen": seen,
        "is_own_report": False,
        "status": "AGGREGATED",
        "location_type": "sensor",
    }
    row.update(extra)
    return row


def _coordinator(hass: HomeAssistant | None) -> Any:
    """A coordinator wired for the real cache methods (``__new__`` pattern)."""
    coord = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coord.hass = hass
    coord._device_location_data = {}
    coord._device_names = {}
    coord._device_update_history = {}
    coord._round_trip_anchors = {}
    coord._identity_key_to_devices = {}
    counts: Counter[str] = Counter()
    coord.increment_stat = lambda name, *_a, **_k: counts.update([name])
    coord.stat_counts = counts
    coord._apply_report_type_cooldown = lambda *_a, **_k: None
    coord._is_on_hass_loop = lambda: True
    coord._run_on_hass_loop = lambda *_a, **_k: None
    return coord


@pytest.fixture(autouse=True)
def _wall_clock(freezer: FrozenDateTimeFactory) -> None:
    """Wall clock after every ``last_seen`` here: a future stamp is rejected."""
    freezer.move_to(datetime.fromtimestamp(T0 + 900, tz=UTC))


# --- Small methods and guards (no Home Assistant instance needed) ---


def test_seed_device_last_seen_stores_the_stamp() -> None:
    coord = _coordinator(None)
    coord._present_last_seen = {}
    coord.seed_device_last_seen("dev", T0)
    assert coord._present_last_seen == {"dev": T0}


def test_interval_history_store_is_created_on_first_use() -> None:
    """Without a history store the first stamp creates it; older stamps are ignored."""
    coord = _coordinator(None)
    del coord._device_update_history
    coord._track_device_interval("dev", T0)
    coord._track_device_interval("dev", T0 + 60)
    coord._track_device_interval("dev", T0)
    assert list(coord._device_update_history["dev"]) == [T0, T0 + 60]


def test_anchor_metadata_ignores_an_empty_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty payload returns before any work; the cached row stays the object."""

    def _fail(_data: Any) -> Any:
        raise AssertionError("an empty payload must return before any work")

    monkeypatch.setattr(cache_mod, "drop_proto3_defaults", _fail)
    coord = _coordinator(None)
    row = _row()
    coord._device_location_data["dev"] = row
    coord._persist_anchor_metadata("dev", {})
    assert coord._device_location_data["dev"] is row


@pytest.mark.parametrize(("clear", "kept"), [(True, False), (False, True)])
def test_anchor_metadata_clears_metadata_only_once_coordinates_arrive(
    clear: bool, kept: bool
) -> None:
    """With ``clear_metadata_only`` a stale ``metadata_only`` flag goes; without, it stays."""
    coord = _coordinator(None)
    coord._device_location_data["dev"] = {**_row(), "metadata_only": True}
    coord._persist_anchor_metadata(
        "dev", {**_row(), "pair_date": 1_700_000_000}, clear_metadata_only=clear
    )
    stored = coord._device_location_data["dev"]
    assert stored["pair_date"] == 1_700_000_000
    assert ("metadata_only" in stored) is kept


def test_update_off_the_loop_is_marshalled_with_its_source() -> None:
    """Called from a worker thread, the update is handed to the loop, not run."""
    coord = _coordinator(None)
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    coord._is_on_hass_loop = lambda: False
    coord._run_on_hass_loop = lambda *args, **kwargs: calls.append((args, kwargs))
    row = _row()
    coord.update_device_cache("dev", row, source="poll")
    assert calls == [((coord.update_device_cache, "dev", row), {"source": "poll"})]
    assert coord._device_location_data == {}


def test_update_ignores_a_payload_that_is_not_a_dict() -> None:
    coord = _coordinator(None)
    coord.update_device_cache("dev", [1.0, 2.0])
    assert coord._device_location_data == {}


def test_significance_rejects_a_payload_that_is_not_a_dict() -> None:
    coord = _coordinator(None)
    coord._device_location_data["dev"] = _row()
    assert coord._is_significant_update("dev", "not a dict") is False


def test_fusion_accepts_unfused_when_the_cached_longitude_is_unreadable() -> None:
    """A cached row without a usable longitude is no baseline: accept as is."""
    coord = _coordinator(None)
    coord._device_location_data["dev"] = {**_row(), "longitude": "n/a"}
    new = _row((30.0, 0.0), seen=T0 + 60)
    expected = (new["latitude"], new["longitude"])
    assert coord._fuse_and_gate("dev", new) is True
    assert (new["latitude"], new["longitude"]) == expected
    assert "_fused_applied" not in new


def test_trusted_anchor_without_accuracy_snaps_back_and_keeps_the_new_radius() -> None:
    """Snap-back to a trusted anchor that has no accuracy keeps the report's own radius."""
    coord = _coordinator(None)
    anchor = {**_row(location_type="trusted"), "accuracy": None, "altitude": 7.0}
    coord._device_location_data["dev"] = anchor
    new = _row((10.0, 0.0), accuracy=20.0, seen=T0 + 60)
    assert coord._fuse_and_gate("dev", new) is True
    assert (new["latitude"], new["longitude"]) == (
        anchor["latitude"],
        anchor["longitude"],
    )
    assert new["accuracy"] == 20.0
    assert new["altitude"] == 7.0
    assert new["status"] == "Stationary (at Anchor)"


@pytest.mark.parametrize("huge", [1e155, 1e200])
def test_fusion_of_radii_beyond_float_squares_is_accepted_unfused(huge: float) -> None:
    """A radius whose square overflows is accepted unfused instead of raising."""
    coord = _coordinator(None)
    coord._device_location_data["dev"] = _row(accuracy=huge)
    new = _row((10.0, 0.0), accuracy=huge, seen=T0 + 60)
    expected = (new["latitude"], new["longitude"])
    assert coord._fuse_and_gate("dev", new) is True
    assert (new["latitude"], new["longitude"]) == expected
    assert "_fused_applied" not in new


def test_one_radius_beyond_float_squares_weighs_nothing() -> None:
    """One overflowing radius weighs 0: the fix keeps the other side, like 1e100 m.

    FUSION-INV-14: the kept radius is the cached one, aged by the 60 s gap.
    """
    results = []
    for huge in (1e100, 1e200):
        coord = _coordinator(None)
        coord._device_location_data["dev"] = _row(accuracy=20.0)
        new = _row((0.0, 100.0), accuracy=huge, seen=T0 + 60)
        assert coord._fuse_and_gate("dev", new) is True
        assert new["_fused_applied"] is True
        results.append((new["latitude"], new["longitude"], new["accuracy"]))
    lat, lon = _place(0.0, 0.0)
    for got_lat, got_lon, accuracy in results:
        assert got_lat == pytest.approx(lat, abs=1e-12)
        assert got_lon == pytest.approx(lon, abs=1e-12)
        assert accuracy == pytest.approx(20.0 + 60 * cache_mod.FUSION_AGING_SPEED_MPS)


def test_fusion_still_fuses_just_below_the_overflow_bound() -> None:
    """Control: below the bound the weights are positive and the fusion runs."""
    coord = _coordinator(None)
    coord._device_location_data["dev"] = _row(accuracy=1e150)
    new = _row((10.0, 0.0), accuracy=1e150, seen=T0 + 60)
    assert coord._fuse_and_gate("dev", new) is True
    assert new["_fused_applied"] is True


# --- The full ``update_device_cache`` path ---


@pytest.mark.asyncio
async def test_cached_dict_and_list_metadata_are_carried_as_copies(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """A report without metadata keeps the cached ones, copied, not shared."""
    coord = _coordinator(hass)
    registration = {"pairDate": 1_700_000_000}
    anchors_debug = [1, 2, 3]
    coord.update_device_cache(
        "dev",
        _row(deviceRegistration=registration, time_anchors_debug=anchors_debug),
    )
    first = coord._device_location_data["dev"]
    coord.update_device_cache("dev", _row((300.0, 0.0), seen=T0 + 600))
    second = coord._device_location_data["dev"]

    assert second["last_seen"] == T0 + 600
    assert second["deviceRegistration"] == registration
    assert second["time_anchors_debug"] == anchors_debug
    assert second["deviceRegistration"] is not first["deviceRegistration"]
    assert second["time_anchors_debug"] is not first["time_anchors_debug"]


@pytest.mark.asyncio
async def test_truthy_metadata_only_flag_is_cleared_when_coordinates_arrive(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Only ``True`` keeps the flag; another truthy value with coordinates clears it."""
    coord = _coordinator(hass)
    coord.update_device_cache("dev", _row(metadata_only=1))
    assert "metadata_only" not in coord._device_location_data["dev"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "hook",
    ["_record_semantic_label", "_apply_semantic_mapping", "_ensure_device_name_cache"],
)
async def test_missing_optional_hook_does_not_stop_the_commit(
    hass: HomeAssistant, use_real_homeassistant_modules: None, hook: str
) -> None:
    coord = _coordinator(hass)
    setattr(coord, hook, None)
    row = _row(name="Tag")
    coord.update_device_cache("dev", row)
    stored = coord._device_location_data["dev"]
    assert (stored["latitude"], stored["last_seen"]) == (row["latitude"], T0)
    if hook == "_ensure_device_name_cache":
        assert coord._device_names == {}
    else:
        assert coord._device_names == {"dev": "Tag"}


@pytest.mark.asyncio
async def test_report_hint_counts_a_crowd_update_and_is_stripped(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    coord = _coordinator(hass)
    coord.update_device_cache("dev", _row(_report_hint="crowd"))
    assert coord.stat_counts["crowd_sourced_updates"] == 1
    assert "_report_hint" not in coord._device_location_data["dev"]


@pytest.mark.asyncio
async def test_consume_marker_without_an_anchor_store_does_not_crash(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """A consume marker with no anchor store commits the row and touches nothing."""
    coord = _coordinator(hass)
    coord._round_trip_anchors = None
    coord.update_device_cache("dev", _row(_round_trip_anchor_consume=True))
    assert coord._device_location_data["dev"]["last_seen"] == T0
    assert "_round_trip_anchor_consume" not in coord._device_location_data["dev"]
    assert coord._round_trip_anchors is None


@pytest.mark.asyncio
async def test_missing_identity_registrar_still_propagates(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    coord = _coordinator(hass)
    coord._register_identity_key = None
    coord._identity_key_to_devices = {KEY: {"dev", "sib"}}
    row = _row(identity_key=KEY_HEX)
    coord.update_device_cache("dev", row)
    assert coord._device_location_data["sib"]["latitude"] == row["latitude"]


@pytest.mark.asyncio
async def test_resolver_refresh_without_a_scheduler_still_resets_the_offset(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """A new identity key resets the resolver offset even with no scheduler hook."""
    coord = _coordinator(hass)
    resets: list[str] = []
    coord._reset_resolver_offset = resets.append
    coord._schedule_eid_resolver_refresh = None
    coord.update_device_cache("dev", _row(identity_key=KEY_HEX))
    assert resets == ["dev"]
    assert coord._device_location_data["dev"]["identity_key"] == KEY


# --- Propagation to devices that share one tracker ---


def _shared_coordinator(hass: HomeAssistant) -> Any:
    coord = _coordinator(hass)
    coord._identity_key_to_devices = {KEY: {"dev", "sib"}}
    return coord


@pytest.mark.asyncio
async def test_propagation_of_an_empty_location_does_nothing(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    coord = _shared_coordinator(hass)
    coord._propagate_location_to_shared_devices("dev", {})
    assert coord._device_location_data == {}


@pytest.mark.asyncio
async def test_propagation_takes_the_identity_from_the_cached_source_row(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """A location without an identity key uses the key of the cached source row."""
    coord = _shared_coordinator(hass)
    coord._device_location_data["dev"] = {**_row(), "identity_key": KEY}
    location = _row((40.0, 0.0), seen=T0 + 60)
    coord._propagate_location_to_shared_devices("dev", location)
    assert coord._device_location_data["sib"]["latitude"] == location["latitude"]


@pytest.mark.asyncio
async def test_propagation_without_any_identity_does_nothing(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    coord = _shared_coordinator(hass)
    coord._device_location_data["dev"] = _row()
    coord._propagate_location_to_shared_devices("dev", _row((40.0, 0.0), seen=T0 + 60))
    assert "sib" not in coord._device_location_data


@pytest.mark.asyncio
@pytest.mark.parametrize("store", [None, {}])
async def test_propagated_supersede_without_anchors_does_not_crash(
    hass: HomeAssistant, use_real_homeassistant_modules: None, store: Any
) -> None:
    coord = _shared_coordinator(hass)
    coord._round_trip_anchors = store
    location = _row(seen=T0 + 60, identity_key=KEY)
    coord._propagate_location_to_shared_devices("dev", location, supersede_anchors=True)
    assert coord._device_location_data["sib"]["last_seen"] == T0 + 60
    assert coord._round_trip_anchors == store


@pytest.mark.asyncio
async def test_propagated_seed_without_an_anchor_store_does_not_crash(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """No store, nothing to seed: the target adopts the row, the store stays absent."""
    coord = _shared_coordinator(hass)
    coord._round_trip_anchors = None
    location = _row(seen=T0 + 60, identity_key=KEY)
    seed = {"lat": location["latitude"], "lon": location["longitude"], "ts": T0}
    coord._propagate_location_to_shared_devices("dev", location, seed_anchors=seed)
    assert coord._device_location_data["sib"]["last_seen"] == T0 + 60
    assert coord._round_trip_anchors is None


@pytest.mark.asyncio
async def test_update_with_radii_beyond_float_squares_commits(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """End to end: a second report with an overflowing radius no longer raises."""
    coord = _coordinator(hass)
    coord.update_device_cache("dev", _row(accuracy=1e200))
    new = _row((10.0, 0.0), accuracy=1e200, seen=T0 + 60)
    coord.update_device_cache("dev", new)
    stored = coord._device_location_data["dev"]
    assert stored["last_seen"] == T0 + 60
    assert (stored["latitude"], stored["longitude"]) == (
        new["latitude"],
        new["longitude"],
    )
