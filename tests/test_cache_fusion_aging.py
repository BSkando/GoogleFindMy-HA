# tests/test_cache_fusion_aging.py
"""Overlap fusion over a time gap: the cached radius ages before it is weighed.

Each test pins one rule of the aged overlap fusion as behaviour, not as a
number: the expectations come from the inputs (raw positions, raw radii,
stamps), from the reference model in ``tests/helpers/fusion_oracle.py`` and
from the module constants ``FUSION_AGING_SPEED_MPS`` (v) and
``FUSION_MAX_SHIFT_M`` (D). Most tests run again with other values of v and D
(``fusion_constants``), so a later change of either value passes as long as the
behaviour holds, and fails once it brings back an earlier bug. Two guardrail
tests read the module value on purpose and bound how far v and D may go.

Every test names its invariant (``FUSION-INV-n``); the list lives in
``custom_components/googlefindmy/AGENTS.md`` and
``tests/test_fusion_invariant_contract.py`` keeps both sides in step.

Geometry is fictitious: offsets in metres from a point in the open Atlantic.
The incident numbers (an 11.466 m own fix at home, a 300 m crowd report at a
school 286 m north) are those of an observed morning.
"""

from __future__ import annotations

import ast
import math
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from freezegun.api import FrozenDateTimeFactory
from homeassistant.core import HomeAssistant
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st

from custom_components.googlefindmy.coordinator import cache as cache_mod
from tests.helpers.fusion_oracle import (
    Point,
    fraction_along,
    fuse,
    haversine_m,
    honesty_bound,
    normalize_epoch,
    place,
)
from tests.test_cache_update_branches import _coordinator

ROOT = Path(__file__).resolve().parents[1]
CACHE_PY = ROOT / "custom_components" / "googlefindmy" / "coordinator" / "cache.py"

ORIGIN: Point = (45.0, -30.0)  # fictitious, not a place anyone lives
T0 = 1_800_000_000.0
HOME = ORIGIN
SCHOOL = place(ORIGIN, 0.0, 286.0)  # due north, on the same meridian
OWN_ACC = 11.466
SCHOOL_ACC = 300.0
HOME_ZONE_RADIUS_M = 32.0
# Guardrail of the shift bound (FUSION-INV-10); every bound check below is taken
# against min(D, this), so an unbounded D cannot pass by reading itself.
MAX_SHIFT_GUARDRAIL_M = 15.0
FUSED = "Fused (Weighted)"

FUSION_COMBOS = [
    pytest.param((None, None), id="mod_v-mod_D"),
    pytest.param((None, 5.0), id="mod_v-D5"),
    pytest.param((None, 15.0), id="mod_v-D15"),
    pytest.param((0.33, None), id="v033-mod_D"),
    pytest.param((0.5, None), id="v05-mod_D"),
    pytest.param((2.0, None), id="v2-mod_D"),
    pytest.param((2.3, None), id="v23-mod_D"),
    pytest.param((0.33, 5.0), id="inj_v033_D5"),
    pytest.param((0.33, 15.0), id="inj_v033_D15"),
    pytest.param((0.5, 5.0), id="inj_v05_D5"),
    pytest.param((0.5, 15.0), id="inj_v05_D15"),
    pytest.param((2.0, 5.0), id="inj_v2_D5"),
    pytest.param((2.0, 15.0), id="inj_v2_D15"),
    pytest.param((2.3, 5.0), id="inj_v23_D5"),
    pytest.param((2.3, 15.0), id="inj_v23_D15"),
]


@pytest.fixture(params=FUSION_COMBOS)
def fusion_constants(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> tuple[float, float]:
    """Inject v and D on the defining module; None keeps the module's value.

    The values span the guardrails (v from just above the school-run floor to
    the smoothing ceiling, D from 5 m to 15 m), so every expectation below has
    to hold for any value a later change may pick inside them.
    """
    return inject_fusion_constants(request.param, monkeypatch)


def inject_fusion_constants(
    combo: tuple[float | None, float | None], monkeypatch: pytest.MonkeyPatch
) -> tuple[float, float]:
    """Set v and D on the defining module; shared with the reference suite."""
    speed, bound = combo
    if speed is not None:
        monkeypatch.setattr(cache_mod, "FUSION_AGING_SPEED_MPS", speed, raising=True)
    if bound is not None:
        monkeypatch.setattr(cache_mod, "FUSION_MAX_SHIFT_M", bound, raising=True)
    return cache_mod.FUSION_AGING_SPEED_MPS, cache_mod.FUSION_MAX_SHIFT_M


def _clock(freezer: FrozenDateTimeFactory, wall: float) -> None:
    """Freeze the wall clock after the stamps: a future stamp is dropped."""
    freezer.move_to(datetime.fromtimestamp(wall, tz=UTC))


def _report(
    point: Point,
    accuracy: float | None,
    seen: float | None,
    *,
    own: bool = False,
    with_accuracy: bool = True,
    **extra: Any,
) -> dict[str, Any]:
    """A report as the decrypt layer hands it to the cache."""
    row: dict[str, Any] = {
        "latitude": point[0],
        "longitude": point[1],
        "is_own_report": own,
        "status": "AGGREGATED",
        "location_type": "sensor",
    }
    if with_accuracy:
        row["accuracy"] = accuracy
    if seen is not None:
        row["last_seen"] = seen
    row.update(extra)
    return row


def _pos(row: dict[str, Any]) -> Point:
    return float(row["latitude"]), float(row["longitude"])


def _row(coord: Any) -> dict[str, Any]:
    return dict(coord._device_location_data["dev"])


def _fuse_directly(
    coord: Any, existing: dict[str, Any], new: dict[str, Any]
) -> dict[str, Any]:
    """Run ``_apply_weighted_location_fusion`` against a pre-filled row."""
    coord._device_location_data["dev"] = dict(existing)
    payload = dict(new)
    assert coord._apply_weighted_location_fusion("dev", payload) is True
    return payload


def _case_0812(
    freezer: FrozenDateTimeFactory, gap: float, *, wall: float | None = None
) -> dict[str, Any]:
    """The morning of the incident: own fix at home, then the school report."""
    _clock(freezer, T0 + gap + 30 if wall is None else wall)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _report(HOME, OWN_ACC, T0, own=True))
    coord.update_device_cache("dev", _report(SCHOOL, SCHOOL_ACC, T0 + gap))
    return _row(coord)


# --- R1, R2: the incident and its morning chain ---------------------------


def test_long_silence_shows_the_new_report(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-1: after a long silence the coarse new report is shown, not the old place."""
    _speed, bound = fusion_constants
    row = _case_0812(freezer, 11_940)
    assert row["status"] == FUSED  # reached the overlap branch
    assert haversine_m(_pos(row), SCHOOL) <= bound + 1e-6
    assert row["accuracy"] >= SCHOOL_ACC - 0.01


async def _setup_home_zone(hass: HomeAssistant) -> None:
    """Load ``zone.home`` and check that a lookup finds it."""
    from homeassistant.components import zone

    zone.async_setup_track_zone_entity_ids(hass)
    hass.states.async_set(
        "zone.home",
        "0",
        {
            "latitude": HOME[0],
            "longitude": HOME[1],
            "radius": HOME_ZONE_RADIUS_M,
            "friendly_name": "Home",
        },
    )
    await hass.async_block_till_done()
    active = zone.async_active_zone(hass, HOME[0], HOME[1], 0.0)
    assert active is not None and active.entity_id == "zone.home", "zone not loaded"


@pytest.mark.asyncio
async def test_school_morning_chain_never_shows_the_error_signature(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    fusion_constants: tuple[float, float],
) -> None:
    """FUSION-INV-2: a chain of coarse school reports never shows home with a small radius."""
    speed, bound = fusion_constants
    await _setup_home_zone(hass)
    coord = _coordinator(hass)
    _clock(freezer, T0 + 30)
    coord.update_device_cache("dev", _report(HOME, OWN_ACC, T0, own=True))
    reports = [(OWN_ACC, T0)]
    for seen in (T0 + 2640, T0 + 3540):  # 07:00 and 07:15 after a 06:16 fix
        before = _row(coord)
        _clock(freezer, seen + 30)
        coord.update_device_cache("dev", _report(SCHOOL, SCHOOL_ACC, seen))
        reports.append((SCHOOL_ACC, seen))
        row = _row(coord)
        held = coord.get_outlier_hold_state("dev") == "held"
        assert row["status"] == FUSED or held
        held_unchanged = held and all(
            row[key] == before[key]
            for key in ("latitude", "longitude", "accuracy", "last_seen")
        )
        near_school = haversine_m(_pos(row), SCHOOL) <= bound + 1e-6
        assert held_unchanged or near_school, row
        signature = (
            haversine_m(_pos(row), HOME) <= HOME_ZONE_RADIUS_M
            and normalize_epoch(row["last_seen"]) == normalize_epoch(seen)
            and row["accuracy"] < honesty_bound(reports, seen, speed=speed) - 1e-6
        )
        assert not signature, row


# --- R3, R4: sequences of overlapping reports -----------------------------

# A step of a report sequence: raw radius, stamp offset from T0 in seconds
# (fractions on purpose: stamps are stored as whole seconds), bearing in
# degrees and the share of the overlap distance the report lies away.
_SIGMA = st.floats(0.5, 2000.0, allow_nan=False, allow_infinity=False)
_STEP = st.tuples(
    _SIGMA,
    st.floats(0.0, 172_800.0, allow_nan=False, allow_infinity=False),
    st.floats(0.0, 360.0, allow_nan=False, allow_infinity=False),
    st.floats(0.0, 1.0, allow_nan=False, allow_infinity=False),
)
_SEQUENCES = st.lists(_STEP, min_size=2, max_size=6)
_ORIGINS = st.sampled_from([ORIGIN, (60.0, -30.0)])
_SEQUENCE_WALL = T0 + 172_830
# 60 deg north, 700 m east and 700 m north, 800 m against 900 m at the same
# second: the case in which a fraction taken along the haversine distance
# alone overshoots the bound by up to ~0.5 mm.
_HIGH_LATITUDE_EXAMPLE = [
    (800.0, 0.0, 0.0, 0.0),
    (900.0, 0.0, 45.0, math.hypot(700.0, 700.0) / (0.9 * 1700.0)),
]
# 0.9 s against 1.1 s: 0.2 s apart raw, one whole second apart as stored.
_FRACTIONAL_STAMP_EXAMPLE = [(11.0, 0.9, 0.0, 0.0), (15.0, 1.1, 0.0, 0.2)]


def _drive_sequence(
    coord: Any, steps: list[tuple[float, float, float, float]], origin: Point
) -> list[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]]:
    """Feed overlapping reports through ``_fuse_and_gate``; return each step.

    Each report lies at most 0.9 of the overlap distance from the row it meets,
    so every step reaches the overlap branch. A step is (row before, raw
    report, row after).
    """
    stamps = sorted(T0 + step[1] for step in steps)
    first = steps[0]
    coord._device_location_data["dev"] = _report(origin, first[0], stamps[0])
    out = []
    for (sigma, _offset, bearing, share), seen in zip(
        steps[1:], stamps[1:], strict=True
    ):
        before = _row(coord)
        dist = share * 0.9 * (float(before["accuracy"]) + sigma)
        rad = math.radians(bearing)
        point = place(_pos(before), dist * math.sin(rad), dist * math.cos(rad))
        raw = _report(point, sigma, seen)
        payload = dict(raw)
        assert cache_mod.CacheOperations._fuse_and_gate(coord, "dev", payload)
        after = {k: v for k, v in payload.items() if not k.startswith("_")}
        coord._device_location_data["dev"] = after
        out.append((before, raw, after))
    return out


# Hypothesis with a function-scoped fixture: the fixture only injects module
# constants, which stay the same for every example of one test item.
@pytest.mark.hypothesis
@settings(
    derandomize=True,
    max_examples=60,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(steps=_SEQUENCES, origin=_ORIGINS)
@example(steps=_FRACTIONAL_STAMP_EXAMPLE, origin=ORIGIN)
@example(steps=_HIGH_LATITUDE_EXAMPLE, origin=(60.0, -30.0))
def test_honesty_bound_holds_over_report_sequences(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    steps: list[tuple[float, float, float, float]],
    origin: Point,
) -> None:
    """FUSION-INV-3: the published radius never claims more than the aged reports give."""
    speed, _bound = fusion_constants
    _clock(freezer, _SEQUENCE_WALL)
    coord = _coordinator(None)
    reports = [(steps[0][0], T0 + min(step[1] for step in steps))]
    for _before, raw, after in _drive_sequence(coord, steps, origin):
        reports.append((raw["accuracy"], raw["last_seen"]))
        bound = honesty_bound(reports, raw["last_seen"], speed=speed)
        assert after["accuracy"] >= bound - 1e-6, (after["accuracy"], bound)


def _local_xy(origin: Point, point: Point) -> tuple[float, float]:
    """Plane coordinates in metres; an affine map of latitude and longitude."""
    scale = math.pi / 180.0 * 6_371_000.0
    return (
        (point[1] - origin[1]) * math.cos(math.radians(origin[0])) * scale,
        (point[0] - origin[0]) * scale,
    )


@pytest.mark.hypothesis
@settings(
    derandomize=True,
    max_examples=60,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(steps=_SEQUENCES, origin=_ORIGINS)
@example(steps=_FRACTIONAL_STAMP_EXAMPLE, origin=ORIGIN)
@example(steps=_HIGH_LATITUDE_EXAMPLE, origin=(60.0, -30.0))
def test_every_step_stays_on_its_segment_within_the_bound(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    steps: list[tuple[float, float, float, float]],
    origin: Point,
) -> None:
    """FUSION-INV-4: each step lies on its segment, at most D from the dominant input."""
    speed, bound = fusion_constants
    _clock(freezer, _SEQUENCE_WALL)
    coord = _coordinator(None)
    stamps = sorted(T0 + step[1] for step in steps)
    oracle_point, oracle_acc, oracle_seen = origin, steps[0][0], stamps[0]
    for before, raw, after in _drive_sequence(coord, steps, origin):
        new = _pos(raw)
        dt = normalize_epoch(raw["last_seen"]) - normalize_epoch(oracle_seen)
        step = fuse(oracle_point, oracle_acc, new, raw["accuracy"], dt,
                    speed=speed, bound=bound)  # fmt: skip
        dominant = oracle_point if step.old_dominant else new
        published = _pos(after)
        assert (
            haversine_m(published, dominant) <= min(bound, MAX_SHIFT_GUARDRAIL_M) + 1e-6
        )
        # On the segment from the row before to the raw report.
        bx, by = _local_xy(_pos(before), new)
        px, py = _local_xy(_pos(before), published)
        length = math.hypot(bx, by)
        if length > 1e-6:
            assert abs(bx * py - by * px) / length <= 1e-6
            share = (bx * px + by * py) / length**2
            assert -1e-9 <= share <= 1.0 + 1e-9
        assert math.isclose(after["accuracy"], step.accuracy, rel_tol=1e-12,
                            abs_tol=1e-9)  # fmt: skip
        oracle_point, oracle_acc, oracle_seen = (
            step.point,
            step.accuracy,
            raw["last_seen"],
        )


_GEOMETRY = st.tuples(_SIGMA, _SIGMA, st.floats(0.0, 1.0)).map(
    lambda t: (t[0], t[1], t[2] * (t[0] + t[1]))
)


@pytest.mark.hypothesis
@settings(
    derandomize=True,
    max_examples=200,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(geometry=_GEOMETRY, dt=st.floats(0.0, 172_800.0))
@example(geometry=(11.0, 15.0, 4.0), dt=0.0)
@example(geometry=(11.0, 15.0, 0.0), dt=60.0)
@example(geometry=(50.0, 50.0, 33.0), dt=0.0)
def test_aged_fusion_shift_never_exceeds_the_bound(
    fusion_constants: tuple[float, float],
    geometry: tuple[float, float, float],
    dt: float,
) -> None:
    """FUSION-INV-4: the fusion step shifts at most D from the dominant input."""
    speed, bound = fusion_constants
    sigma_old, sigma_new, dist = geometry
    step = cache_mod._aged_fusion(sigma_old, sigma_new, dist, dt)
    assert step is not None
    dominant = 0.0 if step.old_dominant else 1.0
    assert (
        abs(step.fraction - dominant) * dist <= min(bound, MAX_SHIFT_GUARDRAIL_M) + 1e-6
    )
    expected, _old_dominant, _aged = fraction_along(
        sigma_old, sigma_new, dist, dt, speed=speed, bound=bound
    )
    assert step.fraction == pytest.approx(expected, abs=1e-9)


# --- R5: smoothing of close, recent reports --------------------------------


@pytest.mark.parametrize("dt", [0, 10])
def test_close_reports_of_a_resting_tracker_are_still_smoothed(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory, dt: int
) -> None:
    """FUSION-INV-5: two close, recent reports of a resting tracker are still averaged."""
    speed, _bound = fusion_constants
    _clock(freezer, T0 + 40)
    old, new = HOME, place(HOME, 0.0, 4.0)
    fused = _fuse_directly(
        _coordinator(None), _report(old, 11.0, T0), _report(new, 15.0, T0 + dt)
    )
    assert fused["status"] == FUSED
    assert haversine_m(_pos(fused), old) > 1e-3
    assert haversine_m(_pos(fused), new) > 1e-3
    assert fused["accuracy"] == pytest.approx(max(min(11.0 + speed * dt, 15.0), 5.0))


def _minute_old_fix_share(
    freezer: FrozenDateTimeFactory,
) -> tuple[dict[str, Any], float]:
    """A 15 m report 4 m from an 11 m fix a minute old: row and share of the old fix."""
    _clock(freezer, T0 + 90)
    coord = _coordinator(None)
    old, new = HOME, place(HOME, 0.0, 4.0)
    coord.update_device_cache("dev", _report(old, 11.0, T0))
    coord.update_device_cache("dev", _report(new, 15.0, T0 + 60))
    row = _row(coord)
    return row, haversine_m(_pos(row), new) / haversine_m(old, new)


def test_a_minute_old_fix_still_weighs_at_least_one_percent(
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-5: a fix a minute old still holds at least 1 % of the average.

    Reads the module's v on purpose: this is the ceiling of the aging speed.
    """
    row, share = _minute_old_fix_share(freezer)
    assert row["status"] == FUSED  # reached the overlap branch
    assert share >= 0.01, share


@pytest.mark.parametrize("speed", [2.5])
def test_smoothing_guard_catches_a_too_large_speed(
    freezer: FrozenDateTimeFactory, monkeypatch: pytest.MonkeyPatch, speed: float
) -> None:
    """FUSION-INV-5: the ceiling test above fails for an aging speed past it."""
    monkeypatch.setattr(cache_mod, "FUSION_AGING_SPEED_MPS", speed, raising=True)
    row, share = _minute_old_fix_share(freezer)
    assert row["status"] == FUSED
    assert share < 0.01, share


# --- R6, R7: monotone in the gap, negligible after a day ----------------------


@pytest.mark.hypothesis
@settings(
    derandomize=True,
    max_examples=200,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    geometry=_GEOMETRY,
    dt1=st.floats(0.0, 172_800.0),
    extra=st.floats(0.0, 172_800.0),
)
@example(geometry=(OWN_ACC, SCHOOL_ACC, 286.0), dt1=45.0, extra=1.0)
def test_aged_fusion_moves_monotonically_towards_the_new_report(
    fusion_constants: tuple[float, float],
    geometry: tuple[float, float, float],
    dt1: float,
    extra: float,
) -> None:
    """FUSION-INV-6: a longer gap never moves the point back towards the old one."""
    sigma_old, sigma_new, dist = geometry
    first = cache_mod._aged_fusion(sigma_old, sigma_new, dist, dt1)
    later = cache_mod._aged_fusion(sigma_old, sigma_new, dist, dt1 + extra)
    assert first is not None and later is not None
    assert (1 - later.fraction) * dist <= (1 - first.fraction) * dist + 1e-6


def test_position_never_moves_back_as_the_gap_grows(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-6: the incident at 30 s, 46 s and 289 s never steps back home."""
    distances = []
    for gap in (30, 46, 289):
        row = _case_0812(freezer, gap)
        assert row["status"] == FUSED
        distances.append(haversine_m(_pos(row), SCHOOL))
    assert distances[1] <= distances[0] + 1e-6
    assert distances[2] <= distances[1] + 1e-6


def test_a_day_old_fix_has_practically_no_weight(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-7: a day after the precise fix the new report is practically all."""
    speed, _bound = fusion_constants
    gap = 86_400
    row = _case_0812(freezer, gap)
    assert row["status"] == FUSED
    dist = haversine_m(HOME, SCHOOL)
    aged = OWN_ACC + speed * gap
    assert haversine_m(_pos(row), SCHOOL) <= dist * (SCHOOL_ACC / aged) ** 2 + 1e-9
    assert row["accuracy"] == pytest.approx(max(SCHOOL_ACC, 5.0))


# --- R8, R9, R10: constants and their guardrails -------------------------------


def _module_assignments(tree: ast.Module, name: str) -> int:
    count = 0
    for node in tree.body:
        targets: list[ast.expr] = []
        if isinstance(node, ast.Assign):
            targets = list(node.targets)
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
        count += sum(isinstance(t, ast.Name) and t.id == name for t in targets)
    return count


def _default_names(tree: ast.Module) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            defaults = [*node.args.defaults, *node.args.kw_defaults]
            for default in defaults:
                if default is not None:
                    names |= {
                        n.id for n in ast.walk(default) if isinstance(n, ast.Name)
                    }
    return names


def _assert_single_module_constant(name: str, option_words: tuple[str, ...]) -> None:
    tree = ast.parse(CACHE_PY.read_text(encoding="utf-8"))
    assert _module_assignments(tree, name) == 1, name
    assert name not in _default_names(tree), f"{name} copied into a default"
    package = ROOT / "custom_components" / "googlefindmy"
    for path in package.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (
                isinstance(node, ast.ImportFrom)
                and node.module
                and (node.module.endswith("cache"))
            ):
                imported = {alias.name for alias in node.names}
                assert name not in imported, f"{path} copies {name} on import"
    for text_file in (package / "const.py", package / "strings.json"):
        text = text_file.read_text(encoding="utf-8").lower()
        for word in option_words:
            assert word not in text, f"option key {word!r} in {text_file.name}"


def test_constants_are_single_module_level_definitions() -> None:
    """FUSION-INV-8: v and D are module constants read at call time, not options."""
    _assert_single_module_constant(
        "FUSION_AGING_SPEED_MPS", ("fusion_aging", "aging_speed")
    )
    _assert_single_module_constant("FUSION_MAX_SHIFT_M", ("fusion_max", "max_shift"))


def _school_run_distance_from_home(freezer: FrozenDateTimeFactory) -> float:
    row = _case_0812(freezer, 900)
    return haversine_m(_pos(row), HOME)


def test_school_run_leaves_home_within_fifteen_minutes(
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-9: 15 min after the precise fix the school report has left home.

    Reads the module's v on purpose: this is the floor of the aging speed.
    """
    assert _school_run_distance_from_home(freezer) > HOME_ZONE_RADIUS_M


@pytest.mark.parametrize("speed", [0.0, 0.1])
def test_school_run_guard_catches_a_too_small_speed(
    freezer: FrozenDateTimeFactory, monkeypatch: pytest.MonkeyPatch, speed: float
) -> None:
    """FUSION-INV-9: the floor test above fails for an aging speed below it."""
    monkeypatch.setattr(cache_mod, "FUSION_AGING_SPEED_MPS", speed, raising=True)
    assert not _school_run_distance_from_home(freezer) > HOME_ZONE_RADIUS_M


def _shift_bound_within_guardrail(bound: float) -> bool:
    return 0.0 < bound <= MAX_SHIFT_GUARDRAIL_M


def test_shift_bound_stays_within_the_guardrail() -> None:
    """FUSION-INV-10: the shift bound D is a few metres, never more than 15 m."""
    assert _shift_bound_within_guardrail(cache_mod.FUSION_MAX_SHIFT_M)


@pytest.mark.parametrize("bound", [0.0, -1.0, 15.000001, math.inf])
def test_guardrail_rejects_out_of_range_bounds(bound: float) -> None:
    """FUSION-INV-10: the guardrail predicate rejects bounds outside (0, 15]."""
    assert not _shift_bound_within_guardrail(bound)


# --- R11, R12: earlier corrections keep their behaviour -------------------------


@pytest.mark.parametrize("noted", [True, False], ids=["unconfirmed", "control"])
def test_unconfirmed_row_is_not_fused_even_when_close_in_time(
    freezer: FrozenDateTimeFactory, noted: bool
) -> None:
    """FUSION-INV-11: a row published unconfirmed is never averaged with (L5)."""
    _clock(freezer, T0 + 40)
    coord = _coordinator(None)
    if noted:
        coord._device_outlier_hold = {"dev": {"state": "unconfirmed", "last_seen": T0}}
    old, new = HOME, place(HOME, 0.0, 6.0)
    fused = _fuse_directly(coord, _report(old, 11.0, T0), _report(new, 15.0, T0 + 10))
    if noted:
        assert haversine_m(_pos(fused), new) <= 0.01
        assert fused.get("status") != FUSED
    else:
        assert haversine_m(_pos(fused), new) >= 1.0


def test_overlap_never_reaches_the_accuracy_gate_after_a_gap(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-12: an overlapping coarse fix is fused, never refused by #216."""
    speed, bound = fusion_constants
    _clock(freezer, T0 + 330)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _report(HOME, 20.0, T0))
    coord.update_device_cache("dev", _report(HOME, 1600.0, T0 + 300))
    row = _row(coord)
    assert row["status"] == FUSED
    assert coord.stat_counts.get("accuracy_gate_rejects", 0) == 0
    assert haversine_m(_pos(row), HOME) <= bound + 1e-6
    assert row["accuracy"] <= 20.0 + speed * 300 + 1e-9
    assert row["accuracy"] < 1600.0


# --- R16: edge cases ------------------------------------------------------------


def test_negative_gap_ages_like_zero(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-14: an older report does not make the cached row younger."""
    speed, bound = fusion_constants
    _clock(freezer, T0 + 130)
    old, new = HOME, place(HOME, 0.0, 4.0)
    coord = _coordinator(None)
    coord._device_location_data["dev"] = _report(old, 11.0, T0 + 100)
    payload = _report(new, 15.0, T0)
    assert cache_mod.CacheOperations._fuse_and_gate(coord, "dev", payload)
    expected = fuse(old, 11.0, new, 15.0, 0.0, speed=speed, bound=bound)
    assert payload["latitude"] == pytest.approx(expected.point[0], abs=1e-9)
    assert payload["longitude"] == pytest.approx(expected.point[1], abs=1e-9)
    assert payload["accuracy"] == pytest.approx(expected.accuracy)


@pytest.mark.parametrize("missing", ["existing", "new"])
def test_missing_stamp_means_no_aging_but_the_bound_holds(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory, missing: str
) -> None:
    """FUSION-INV-14: without a stamp nothing ages, and the shift bound still holds."""
    speed, bound = fusion_constants
    _clock(freezer, T0 + 30)
    old, new = HOME, place(HOME, 0.0, 33.0)
    existing = _report(old, 50.0, None if missing == "existing" else T0)
    report = _report(new, 50.0, None if missing == "new" else T0 + 20)
    fused = _fuse_directly(_coordinator(None), existing, report)
    expected = fuse(old, 50.0, new, 50.0, 0.0, speed=speed, bound=bound)
    dist = haversine_m(old, new)
    assert haversine_m(_pos(fused), new) == pytest.approx(
        (1 - expected.fraction) * dist, abs=1e-6
    )
    assert haversine_m(_pos(fused), new) <= min(bound, MAX_SHIFT_GUARDRAIL_M) + 1e-6


def test_row_without_accuracy_after_a_gap_keeps_its_own_branch(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-14: a cached row with the error code 0.0 still yields the report's radius."""
    _clock(freezer, T0 + 630)
    old, new = HOME, place(HOME, 0.0, 4.0)
    fused = _fuse_directly(
        _coordinator(None), _report(old, 0.0, T0), _report(new, 12.0, T0 + 600)
    )
    assert fused["status"] == FUSED
    assert fused["accuracy"] == 12.0


@pytest.mark.parametrize("accuracy", [None, 0.0], ids=["none", "zero"])
def test_accuracyless_report_dominating_an_aged_fix_passes_through_as_estimated(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    accuracy: float | None,
) -> None:
    """FUSION-INV-16: a dominating report without a radius passes unaveraged, estimated."""
    _clock(freezer, T0 + 930)
    coord = _coordinator(None)
    report = place(HOME, 0.0, 50.0)
    coord.update_device_cache("dev", _report(HOME, OWN_ACC, T0, own=True))
    coord.update_device_cache("dev", _report(report, accuracy, T0 + 900))
    row = _row(coord)
    assert haversine_m(_pos(row), report) <= 0.01
    assert row["accuracy"] == 200.0
    assert row["accuracy_estimated"] is True
    assert row.get("status") != FUSED
    last_good = coord._device_last_good_location["dev"]
    assert haversine_m(_pos(last_good), HOME) <= 0.01
    assert last_good["accuracy"] == OWN_ACC


@pytest.mark.parametrize("accuracy", [None, 0.0], ids=["none", "zero"])
def test_accuracyless_report_against_a_recent_fix_is_clamped_with_the_aged_radius(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    accuracy: float | None,
) -> None:
    """FUSION-INV-16: against a dominating fix the row keeps the fix's aged radius."""
    speed, bound = fusion_constants
    _clock(freezer, T0 + 90)
    coord = _coordinator(None)
    report = place(HOME, 0.0, 50.0)
    coord.update_device_cache("dev", _report(HOME, OWN_ACC, T0, own=True))
    coord.update_device_cache("dev", _report(report, accuracy, T0 + 60))
    row = _row(coord)
    assert row["status"] == FUSED
    expected = fuse(HOME, OWN_ACC, report, 200.0, 60, speed=speed, bound=bound)
    assert expected.old_dominant  # premise: the fix dominates for every v <= 2.3
    assert row["latitude"] == pytest.approx(expected.point[0], abs=1e-9)
    assert row["longitude"] == pytest.approx(expected.point[1], abs=1e-9)
    assert row["accuracy"] == pytest.approx(OWN_ACC + speed * 60)
    assert row.get("accuracy_estimated") is False


def _estimated_then_measured(
    freezer: FrozenDateTimeFactory, first: str, dt: int
) -> tuple[Any, Point]:
    """First report at home (without a radius, or a real 200 m), then 300 m north."""
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    if first == "estimated":
        coord.update_device_cache("dev", _report(HOME, None, T0, with_accuracy=False))
        row = _row(coord)
        assert row["accuracy"] == 200.0
        assert row["accuracy_estimated"] is True
    else:
        coord.update_device_cache("dev", _report(HOME, 200.0, T0))
    report = place(HOME, 0.0, 100.0)
    coord.update_device_cache("dev", _report(report, SCHOOL_ACC, T0 + dt))
    return coord, report


@pytest.mark.parametrize("first", ["estimated", "measured"])
@pytest.mark.parametrize("dt", [1, 30])
def test_estimated_row_gives_way_to_a_measured_report(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    first: str,
    dt: int,
) -> None:
    """FUSION-INV-16: a measured report is never averaged with an estimated row."""
    coord, report = _estimated_then_measured(freezer, first, dt)
    row = _row(coord)
    if first == "estimated":
        assert haversine_m(_pos(row), report) <= 1e-6
        assert row["accuracy"] == SCHOOL_ACC
        assert row.get("accuracy_estimated") is not True
    else:
        assert row["status"] == FUSED  # the same geometry reaches the overlap branch


def test_trusted_anchor_still_snaps_back_after_a_gap(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-14: an overlapping report still snaps back to a trusted anchor."""
    _clock(freezer, T0 + 3630)
    anchor = _report(HOME, 30.0, T0, location_type="trusted")
    fused = _fuse_directly(
        _coordinator(None), anchor, _report(place(HOME, 0.0, 20.0), 50.0, T0 + 3600)
    )
    assert fused["status"] == "Stationary (at Anchor)"
    assert _pos(fused) == HOME
